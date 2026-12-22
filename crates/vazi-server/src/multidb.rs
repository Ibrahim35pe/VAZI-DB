//! Multi-database server isolation (wave 2, workstream A).
//!
//! Historically one server process served exactly one database (the
//! data-dir root). This module adds a registry of additional named
//! databases in the same process:
//!
//! * Layout: the primary database keeps its existing layout untouched
//!   (`<data_dir>` itself, or `<data_dir>/db` in consensus mode).
//!   Extra databases live in `<data_dir>/databases/<name>/`, each a
//!   fully independent [`VaziDb`] (own catalog, WAL, schema
//!   revisions, change feed). Per-database access grants persist in
//!   `<data_dir>/database-grants.txt` (`<db>\t<identity>` lines).
//! * Isolation: data, tables, schema revisions and sessions are
//!   per-database by construction (separate engine instances).
//!   Users/tokens remain server-global identities; *access* is
//!   scoped per database: the primary database keeps its historical
//!   behaviour (any authenticated identity), while an extra database
//!   requires the admin role or an explicit grant for that identity
//!   name (user or token name). Table/column grants inside a
//!   database are unchanged.
//! * Administration: `CREATE DATABASE [IF NOT EXISTS] name`,
//!   `DROP DATABASE [IF EXISTS] name`,
//!   `GRANT ACCESS ON DATABASE name TO identity`,
//!   `REVOKE ACCESS ON DATABASE name FROM identity` are intercepted
//!   by the server layer (admin role only) on the VZP and HTTP query
//!   paths — the SQL engine itself stays single-database. The same
//!   operations exist as HTTP admin endpoints (`POST /v1/databases`,
//!   `DELETE /v1/databases/{db}`) and on [`crate::ServerHandle`].
//! * Selection: VZP clients name the database in HELLO (as before;
//!   unknown names are still rejected), HTTP query/transaction
//!   bodies accept an optional `"database"` field. The PostgreSQL
//!   frontend and consensus mode serve the primary database only:
//!   consensus replicates one database's log, so extra databases are
//!   refused there rather than silently diverging per node.
//! * Drop safety: dropping refuses while sessions are active on that
//!   database; the directory is removed after unregistering.

use crate::{Identity, Shared};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, RwLock};
use vazi_core::{ErrorCode, Result, VaziError};
use vazi_protocol::Role;
use vazi_sql::{EncryptionKey, QueryResult, VaziDb};

/// Names that would collide with server-internal directories/state.
const RESERVED: &[&str] = &[
    "databases",
    "blobs",
    "tls",
    "raft",
    "db",
    "vazi-data",
    "database-grants",
];

pub fn validate_database_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() > 64 {
        return Err(VaziError::invalid(
            "database name must be 1..=64 characters",
        ));
    }
    if !name
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
        || !name.chars().next().unwrap().is_ascii_alphabetic()
    {
        return Err(VaziError::invalid(format!(
            "invalid database name {name:?}: start with a letter, then letters/digits/_/-"
        )));
    }
    if RESERVED.contains(&name.to_ascii_lowercase().as_str()) {
        return Err(VaziError::invalid(format!(
            "database name {name:?} is reserved"
        )));
    }
    Ok(())
}

struct RegistryInner {
    /// Extra databases by name (primary is NOT in here).
    dbs: HashMap<String, Arc<VaziDb>>,
    /// db name -> identity names granted access (non-admin).
    grants: HashMap<String, HashSet<String>>,
    /// Databases being dropped: hidden from `get`/`list`/`exists`
    /// so no new session can start while the drop is in flight.
    closing: HashSet<String>,
}

pub struct DatabaseRegistry {
    data_dir: PathBuf,
    primary_name: String,
    encryption: Option<EncryptionKey>,
    max_record_bytes: usize,
    /// False in consensus mode: extra databases are refused.
    enabled: bool,
    inner: RwLock<RegistryInner>,
    /// Serializes create/drop/grant persistence.
    admin_lock: Mutex<()>,
}

impl DatabaseRegistry {
    /// Open the registry: scan `<data_dir>/databases/*` and reopen
    /// every database found, load grants. A directory that fails to
    /// open fails startup (never silently skip a database).
    pub fn open(
        data_dir: &std::path::Path,
        primary_name: &str,
        encryption: Option<EncryptionKey>,
        max_record_bytes: usize,
        enabled: bool,
    ) -> Result<Arc<DatabaseRegistry>> {
        let root = data_dir.join("databases");
        let mut dbs = HashMap::new();
        if enabled && root.is_dir() {
            let mut names: Vec<String> = Vec::new();
            for entry in std::fs::read_dir(&root)? {
                let entry = entry?;
                if entry.file_type()?.is_dir() {
                    names.push(entry.file_name().to_string_lossy().into_owned());
                }
            }
            names.sort();
            for name in names {
                validate_database_name(&name)?;
                if name == primary_name {
                    return Err(VaziError::invalid(format!(
                        "extra database {name:?} shadows the primary database name"
                    )));
                }
                let db = VaziDb::open_named_with_config(
                    &root.join(&name),
                    &name,
                    encryption.clone(),
                    max_record_bytes,
                )?;
                dbs.insert(name, db);
            }
        }
        let mut grants: HashMap<String, HashSet<String>> = HashMap::new();
        let grants_path = data_dir.join("database-grants.txt");
        if grants_path.is_file() {
            for line in std::fs::read_to_string(&grants_path)?.lines() {
                if let Some((db, identity)) = line.split_once('\t') {
                    if dbs.contains_key(db) {
                        grants
                            .entry(db.to_string())
                            .or_default()
                            .insert(identity.to_string());
                    }
                }
            }
        }
        Ok(Arc::new(DatabaseRegistry {
            data_dir: data_dir.to_path_buf(),
            primary_name: primary_name.to_string(),
            encryption,
            max_record_bytes,
            enabled,
            inner: RwLock::new(RegistryInner {
                dbs,
                grants,
                closing: HashSet::new(),
            }),
            admin_lock: Mutex::new(()),
        }))
    }

    pub fn enabled(&self) -> bool {
        self.enabled
    }

    pub fn primary_name(&self) -> &str {
        &self.primary_name
    }

    fn require_enabled(&self) -> Result<()> {
        if self.enabled {
            Ok(())
        } else {
            Err(VaziError::invalid(
                "multiple databases are not available in consensus mode \
                 (consensus replicates the primary database only)",
            ))
        }
    }

    /// Extra database names, sorted.
    pub fn list(&self) -> Vec<String> {
        let inner = self.inner.read().unwrap();
        let mut names: Vec<String> = inner
            .dbs
            .keys()
            .filter(|name| !inner.closing.contains(*name))
            .cloned()
            .collect();
        names.sort();
        names
    }

    pub fn get(&self, name: &str) -> Option<Arc<VaziDb>> {
        let inner = self.inner.read().unwrap();
        if inner.closing.contains(name) {
            return None;
        }
        inner.dbs.get(name).cloned()
    }

    pub fn exists(&self, name: &str) -> bool {
        if name == self.primary_name {
            return true;
        }
        let inner = self.inner.read().unwrap();
        inner.dbs.contains_key(name) && !inner.closing.contains(name)
    }

    /// True when `db` is still the registered instance for `name`
    /// (not dropped / being dropped). Session openers re-check
    /// after connecting to close the drop race: a handle cloned
    /// just before the drop must not yield a live session on a
    /// database whose directory is being deleted.
    pub fn is_registered(&self, name: &str, db: &Arc<VaziDb>) -> bool {
        if name == self.primary_name {
            return true;
        }
        let inner = self.inner.read().unwrap();
        !inner.closing.contains(name)
            && inner
                .dbs
                .get(name)
                .map(|registered| Arc::ptr_eq(registered, db))
                .unwrap_or(false)
    }

    pub fn create(&self, name: &str) -> Result<Arc<VaziDb>> {
        self.require_enabled()?;
        validate_database_name(name)?;
        if name == self.primary_name {
            return Err(VaziError::invalid(format!(
                "database {name:?} already exists (it is the primary database)"
            )));
        }
        let _guard = self.admin_lock.lock().unwrap();
        if self.inner.read().unwrap().dbs.contains_key(name) {
            return Err(VaziError::invalid(format!(
                "database {name:?} already exists"
            )));
        }
        let dir = self.data_dir.join("databases").join(name);
        std::fs::create_dir_all(&dir)?;
        let db = match VaziDb::open_named_with_config(
            &dir,
            name,
            self.encryption.clone(),
            self.max_record_bytes,
        ) {
            Ok(db) => db,
            Err(e) => {
                // Do not leave an empty directory that would
                // resurrect as a database on the next startup scan.
                let _ = std::fs::remove_dir_all(&dir);
                return Err(e);
            }
        };
        self.inner
            .write()
            .unwrap()
            .dbs
            .insert(name.to_string(), db.clone());
        Ok(db)
    }

    /// Drop an extra database: unregister, forget grants, delete its
    /// directory. Refused for the primary database and while sessions
    /// are active on it.
    pub fn drop_database(&self, name: &str) -> Result<()> {
        self.require_enabled()?;
        if name == self.primary_name {
            return Err(VaziError::invalid(
                "cannot drop the primary database of a running server",
            ));
        }
        let _guard = self.admin_lock.lock().unwrap();
        // Mark closing first: from here `get` hides the database,
        // so no new session can start; sessions that cloned the
        // handle just before are caught by the active check below
        // and by the opener's post-connect `is_registered` check.
        let db = {
            let mut inner = self.inner.write().unwrap();
            if inner.closing.contains(name) {
                return Err(VaziError::invalid(format!(
                    "database {name:?} is already being dropped"
                )));
            }
            let db = inner.dbs.get(name).cloned().ok_or_else(|| {
                VaziError::new(
                    ErrorCode::UndefinedTable,
                    format!("database {name:?} does not exist"),
                )
            })?;
            inner.closing.insert(name.to_string());
            db
        };
        let unclose = |registry: &Self| {
            registry.inner.write().unwrap().closing.remove(name);
        };
        let active = db.list_sessions().len();
        if active > 0 {
            unclose(self);
            return Err(VaziError::invalid(format!(
                "database {name:?} has {active} active session(s); disconnect them first"
            )));
        }
        // Move the directory aside before unregistering: every
        // failure after this point can be rolled back by renaming
        // it back, instead of leaving a half-dropped database
        // (unregistered in memory, grants file stale, directory
        // resurrecting on restart).
        let dir = self.data_dir.join("databases").join(name);
        let trash = self.data_dir.join(format!(
            ".dropped-{name}-{}-{}",
            std::process::id(),
            vazi_core::audit::now_micros()
        ));
        if dir.exists() {
            if let Err(e) = std::fs::rename(&dir, &trash) {
                unclose(self);
                return Err(e.into());
            }
        }
        let saved_grants = {
            let mut inner = self.inner.write().unwrap();
            inner.dbs.remove(name);
            inner.grants.remove(name)
        };
        drop(db);
        if let Err(e) = self.persist_grants() {
            // Roll back: re-register (fresh handle on the restored
            // directory), restore grants, unclose.
            let _ = std::fs::rename(&trash, &dir);
            match VaziDb::open_named_with_config(
                &dir,
                name,
                self.encryption.clone(),
                self.max_record_bytes,
            ) {
                Ok(db) => {
                    let mut inner = self.inner.write().unwrap();
                    inner.dbs.insert(name.to_string(), db);
                    if let Some(grants) = saved_grants {
                        inner.grants.insert(name.to_string(), grants);
                    }
                    inner.closing.remove(name);
                }
                Err(reopen) => {
                    return Err(VaziError::new(
                        e.code,
                        format!(
                            "dropping database {name:?} failed persisting grants ({e}) and reopening it for rollback also failed ({reopen}); directory restored at {} — restart the server to recover it",
                            dir.display()
                        ),
                    ));
                }
            }
            return Err(e);
        }
        {
            let mut inner = self.inner.write().unwrap();
            inner.closing.remove(name);
        }
        if trash.exists() {
            // The database is dropped and grants are persisted; a
            // failure to delete the trash copy is reported but
            // does not resurrect the database (the trash name is
            // outside databases/, so the startup scan ignores it).
            std::fs::remove_dir_all(&trash).map_err(|e| {
                VaziError::new(
                    ErrorCode::Io,
                    format!(
                        "database {name:?} dropped, but deleting its directory copy at {} failed: {e} (remove it manually)",
                        trash.display()
                    ),
                )
            })?;
        }
        Ok(())
    }

    pub fn grant(&self, db: &str, identity: &str) -> Result<()> {
        self.require_enabled()?;
        if !self.exists(db) || db == self.primary_name {
            return Err(VaziError::invalid(format!(
                "grants apply to extra databases; {db:?} is not one"
            )));
        }
        let _guard = self.admin_lock.lock().unwrap();
        let inserted = self
            .inner
            .write()
            .unwrap()
            .grants
            .entry(db.to_string())
            .or_default()
            .insert(identity.to_string());
        if let Err(e) = self.persist_grants() {
            if inserted {
                // Roll back the in-memory grant: memory and disk
                // must not disagree about who has access.
                let mut inner = self.inner.write().unwrap();
                if let Some(set) = inner.grants.get_mut(db) {
                    set.remove(identity);
                }
            }
            return Err(e);
        }
        Ok(())
    }

    pub fn revoke(&self, db: &str, identity: &str) -> Result<bool> {
        self.require_enabled()?;
        let _guard = self.admin_lock.lock().unwrap();
        let removed = self
            .inner
            .write()
            .unwrap()
            .grants
            .get_mut(db)
            .map(|set| set.remove(identity))
            .unwrap_or(false);
        if removed {
            if let Err(e) = self.persist_grants() {
                self.inner
                    .write()
                    .unwrap()
                    .grants
                    .entry(db.to_string())
                    .or_default()
                    .insert(identity.to_string());
                return Err(e);
            }
        }
        Ok(removed)
    }

    pub fn grants(&self, db: &str) -> Vec<String> {
        let inner = self.inner.read().unwrap();
        let mut names: Vec<String> = inner
            .grants
            .get(db)
            .map(|set| set.iter().cloned().collect())
            .unwrap_or_default();
        names.sort();
        names
    }

    /// Access rule: primary = any authenticated identity (historical);
    /// extra = admin, or an explicit grant for the identity name.
    pub fn can_access(&self, db: &str, identity_name: &str, role: Role) -> bool {
        if db == self.primary_name || role == Role::Admin {
            return true;
        }
        self.inner
            .read()
            .unwrap()
            .grants
            .get(db)
            .map(|set| set.contains(identity_name))
            .unwrap_or(false)
    }

    fn persist_grants(&self) -> Result<()> {
        let inner = self.inner.read().unwrap();
        let mut lines: Vec<String> = Vec::new();
        for (db, identities) in &inner.grants {
            for identity in identities {
                lines.push(format!("{db}\t{identity}"));
            }
        }
        lines.sort();
        let path = self.data_dir.join("database-grants.txt");
        let tmp = self.data_dir.join("database-grants.txt.tmp");
        std::fs::write(&tmp, lines.join("\n"))?;
        std::fs::rename(&tmp, &path)?;
        Ok(())
    }
}

/// Server-layer database DDL intercepted before the SQL engine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DatabaseDdl {
    Create { name: String, if_not_exists: bool },
    Drop { name: String, if_exists: bool },
    Grant { db: String, identity: String },
    Revoke { db: String, identity: String },
}

/// Parse `CREATE/DROP DATABASE ...` / `GRANT|REVOKE ACCESS ON
/// DATABASE ...`. Returns None for ordinary SQL (including a
/// multi-statement batch — DDL must be the whole statement).
pub fn parse_database_ddl(sql: &str) -> Option<DatabaseDdl> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    if trimmed.contains(';') {
        return None;
    }
    let words: Vec<&str> = trimmed.split_whitespace().collect();
    let upper: Vec<String> = words.iter().map(|w| w.to_ascii_uppercase()).collect();
    let unquote = |w: &str| w.trim_matches(|c| c == '"' || c == '`').to_string();
    match upper.first().map(|s| s.as_str()) {
        Some("CREATE") if upper.get(1).map(|s| s.as_str()) == Some("DATABASE") => {
            let (if_not_exists, name_idx) = if upper.get(2).map(|s| s.as_str()) == Some("IF")
                && upper.get(3).map(|s| s.as_str()) == Some("NOT")
                && upper.get(4).map(|s| s.as_str()) == Some("EXISTS")
            {
                (true, 5)
            } else {
                (false, 2)
            };
            if words.len() != name_idx + 1 {
                return None;
            }
            Some(DatabaseDdl::Create {
                name: unquote(words[name_idx]),
                if_not_exists,
            })
        }
        Some("DROP") if upper.get(1).map(|s| s.as_str()) == Some("DATABASE") => {
            let (if_exists, name_idx) = if upper.get(2).map(|s| s.as_str()) == Some("IF")
                && upper.get(3).map(|s| s.as_str()) == Some("EXISTS")
            {
                (true, 4)
            } else {
                (false, 2)
            };
            if words.len() != name_idx + 1 {
                return None;
            }
            Some(DatabaseDdl::Drop {
                name: unquote(words[name_idx]),
                if_exists,
            })
        }
        Some("GRANT")
            if upper.get(1).map(|s| s.as_str()) == Some("ACCESS")
                && upper.get(2).map(|s| s.as_str()) == Some("ON")
                && upper.get(3).map(|s| s.as_str()) == Some("DATABASE")
                && upper.get(5).map(|s| s.as_str()) == Some("TO")
                && words.len() == 7 =>
        {
            Some(DatabaseDdl::Grant {
                db: unquote(words[4]),
                identity: unquote(words[6]),
            })
        }
        Some("REVOKE")
            if upper.get(1).map(|s| s.as_str()) == Some("ACCESS")
                && upper.get(2).map(|s| s.as_str()) == Some("ON")
                && upper.get(3).map(|s| s.as_str()) == Some("DATABASE")
                && upper.get(5).map(|s| s.as_str()) == Some("FROM")
                && words.len() == 7 =>
        {
            Some(DatabaseDdl::Revoke {
                db: unquote(words[4]),
                identity: unquote(words[6]),
            })
        }
        _ => None,
    }
}

impl Shared {
    /// Resolve a database name to its handle. `None`/empty/primary
    /// name = the primary database (follows consensus restores).
    pub fn db_named(&self, name: Option<&str>) -> Result<Arc<VaziDb>> {
        match name {
            None | Some("") => Ok(self.db()),
            Some(name) if name == self.databases.primary_name() => Ok(self.db()),
            Some(name) => self.databases.get(name).ok_or_else(|| {
                VaziError::new(
                    ErrorCode::UndefinedTable,
                    format!(
                        "database {name:?} does not exist (this server serves {:?}{})",
                        self.databases.primary_name(),
                        {
                            let extra = self.databases.list();
                            if extra.is_empty() {
                                String::new()
                            } else {
                                format!(" and {}", extra.join(", "))
                            }
                        }
                    ),
                )
            }),
        }
    }

    /// Enforce per-database access for an identity.
    pub fn check_database_access(&self, identity: &Identity, db_name: &str) -> Result<()> {
        if self
            .databases
            .can_access(db_name, &identity.name, identity.role)
        {
            Ok(())
        } else {
            self.audit(
                "permission",
                &identity.name,
                "database_access_denied",
                "failure",
                &format!("database={db_name} role={}", identity.role.as_str()),
            );
            Err(VaziError::new(
                ErrorCode::PermissionDenied,
                format!(
                    "identity {:?} has no access to database {db_name:?} \
                     (an admin can GRANT ACCESS ON DATABASE {db_name} TO {})",
                    identity.name, identity.name
                ),
            ))
        }
    }

    /// If `sql` is database DDL, execute it (admin only) and return
    /// the result; otherwise None and the caller runs normal SQL.
    pub fn execute_database_ddl(
        &self,
        identity: &Identity,
        sql: &str,
    ) -> Option<Result<QueryResult>> {
        let ddl = parse_database_ddl(sql)?;
        Some(self.execute_database_ddl_inner(identity, ddl))
    }

    fn execute_database_ddl_inner(
        &self,
        identity: &Identity,
        ddl: DatabaseDdl,
    ) -> Result<QueryResult> {
        if identity.role != Role::Admin {
            self.audit(
                "permission",
                &identity.name,
                "database_ddl_denied",
                "failure",
                &format!("role={}", identity.role.as_str()),
            );
            return Err(VaziError::new(
                ErrorCode::PermissionDenied,
                "database administration requires the admin role",
            ));
        }
        let message = match ddl {
            DatabaseDdl::Create {
                name,
                if_not_exists,
            } => {
                if if_not_exists && self.databases.exists(&name) {
                    format!("database {name:?} already exists (IF NOT EXISTS)")
                } else {
                    self.databases.create(&name)?;
                    self.audit("admin", &identity.name, "database_create", "success", &name);
                    self.broadcast(
                        "server",
                        format!("{{\"event\":\"database_created\",\"database\":{name:?}}}"),
                    );
                    format!("database {name:?} created")
                }
            }
            DatabaseDdl::Drop { name, if_exists } => {
                if if_exists && !self.databases.exists(&name) {
                    format!("database {name:?} does not exist (IF EXISTS)")
                } else {
                    self.databases.drop_database(&name)?;
                    self.audit("admin", &identity.name, "database_drop", "success", &name);
                    self.broadcast(
                        "server",
                        format!("{{\"event\":\"database_dropped\",\"database\":{name:?}}}"),
                    );
                    format!("database {name:?} dropped")
                }
            }
            DatabaseDdl::Grant { db, identity: who } => {
                self.databases.grant(&db, &who)?;
                self.audit(
                    "admin",
                    &identity.name,
                    "database_grant",
                    "success",
                    &format!("database={db} identity={who}"),
                );
                format!("access to database {db:?} granted to {who:?}")
            }
            DatabaseDdl::Revoke { db, identity: who } => {
                let removed = self.databases.revoke(&db, &who)?;
                self.audit(
                    "admin",
                    &identity.name,
                    "database_revoke",
                    "success",
                    &format!("database={db} identity={who} removed={removed}"),
                );
                format!("access to database {db:?} revoked from {who:?}")
            }
        };
        Ok(QueryResult {
            columns: Vec::new(),
            rows: Vec::new(),
            rows_affected: 0,
            message,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ddl_parsing() {
        assert_eq!(
            parse_database_ddl("CREATE DATABASE shop"),
            Some(DatabaseDdl::Create {
                name: "shop".into(),
                if_not_exists: false
            })
        );
        assert_eq!(
            parse_database_ddl(" create database if not exists \"Shop_2\"; "),
            Some(DatabaseDdl::Create {
                name: "Shop_2".into(),
                if_not_exists: true
            })
        );
        assert_eq!(
            parse_database_ddl("DROP DATABASE IF EXISTS shop"),
            Some(DatabaseDdl::Drop {
                name: "shop".into(),
                if_exists: true
            })
        );
        assert_eq!(
            parse_database_ddl("GRANT ACCESS ON DATABASE shop TO alice"),
            Some(DatabaseDdl::Grant {
                db: "shop".into(),
                identity: "alice".into()
            })
        );
        assert_eq!(
            parse_database_ddl("REVOKE ACCESS ON DATABASE shop FROM alice"),
            Some(DatabaseDdl::Revoke {
                db: "shop".into(),
                identity: "alice".into()
            })
        );
        // Ordinary SQL and batches are not intercepted.
        assert_eq!(parse_database_ddl("CREATE TABLE t (id BIGINT)"), None);
        assert_eq!(parse_database_ddl("CREATE DATABASE a; SELECT 1"), None);
        assert_eq!(parse_database_ddl("GRANT SELECT ON t TO alice"), None);
        assert_eq!(parse_database_ddl("SELECT 1"), None);
    }

    #[test]
    fn name_validation() {
        assert!(validate_database_name("shop_2-x").is_ok());
        for bad in ["", "2shop", "a/b", "../etc", "a b", "blobs", "DATABASES"] {
            assert!(
                validate_database_name(bad).is_err(),
                "{bad:?} must be rejected"
            );
        }
    }
}
