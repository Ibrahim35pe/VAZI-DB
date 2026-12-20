//! Phase 11+12 static sites, embedded in the binary (zero-dep vanilla
//! HTML/CSS/JS, no build step): the Developer Portal (`developer-portal/`)
//! served under `/portal/` and VAZI Studio (`studio/`) under `/studio/`.
//! The embedded copies live inside this crate (`assets/`) so the
//! published crates.io package is self-contained; the repo-root
//! `developer-portal/` and `studio/` trees remain the editable sites.
//! Embedding means the sites always match the server version and there is
//! no filesystem path to traverse — only the exact files below resolve.

/// (url path under the site root, content type, body)
pub struct StaticFile {
    pub path: &'static str,
    pub content_type: &'static str,
    pub body: &'static str,
}

const HTML: &str = "text/html; charset=utf-8";
const CSS: &str = "text/css; charset=utf-8";
const JS: &str = "text/javascript; charset=utf-8";

macro_rules! portal {
    ($path:literal, $ty:expr) => {
        StaticFile {
            path: $path,
            content_type: $ty,
            body: include_str!(concat!("../assets/developer-portal/", $path)),
        }
    };
}
macro_rules! studio {
    ($path:literal, $ty:expr) => {
        StaticFile {
            path: $path,
            content_type: $ty,
            body: include_str!(concat!("../assets/studio/", $path)),
        }
    };
}

pub const PORTAL_FILES: &[StaticFile] = &[
    portal!("index.html", HTML),
    portal!("getting-started.html", HTML),
    portal!("installation.html", HTML),
    portal!("sql-reference.html", HTML),
    portal!("schema-evolution.html", HTML),
    portal!("sdk.html", HTML),
    portal!("api-reference.html", HTML),
    portal!("compatibility.html", HTML),
    portal!("downloads.html", HTML),
    portal!("playground.html", HTML),
    portal!("api-explorer.html", HTML),
    portal!("search.html", HTML),
    portal!("assets/portal.css", CSS),
    portal!("assets/portal.js", JS),
    portal!("assets/playground.js", JS),
    portal!("assets/api-explorer.js", JS),
    portal!("assets/search-index.js", JS),
];

pub const STUDIO_FILES: &[StaticFile] = &[
    studio!("index.html", HTML),
    studio!("assets/studio.css", CSS),
    studio!("assets/studio.js", JS),
];

/// Resolve `path` (already percent-decoded) under `/portal` or `/studio`.
/// `/portal`, `/portal/` and `/studio[/]` map to the site index. Anything
/// not in the embedded table (including `..` tricks) is `None` -> 404.
pub fn lookup(path: &str) -> Option<&'static StaticFile> {
    let (files, rest) = if let Some(rest) = path.strip_prefix("/portal") {
        (PORTAL_FILES, rest)
    } else {
        (STUDIO_FILES, path.strip_prefix("/studio")?)
    };
    if !rest.is_empty() && !rest.starts_with('/') {
        return None; // /portalx is not the portal
    }
    let name = rest.trim_start_matches('/');
    let name = if name.is_empty() { "index.html" } else { name };
    files.iter().find(|f| f.path == name)
}

/// True for paths that belong to a static site (for 404 vs auth routing).
pub fn is_static_path(path: &str) -> bool {
    ["/portal", "/studio"].iter().any(|root| {
        path == *root
            || path
                .strip_prefix(root)
                .map(|rest| rest.starts_with('/'))
                .unwrap_or(false)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn portal_and_studio_indexes_and_assets_resolve() {
        assert_eq!(lookup("/portal").unwrap().path, "index.html");
        assert_eq!(lookup("/portal/").unwrap().path, "index.html");
        assert_eq!(lookup("/studio").unwrap().path, "index.html");
        assert_eq!(
            lookup("/portal/playground.html").unwrap().content_type,
            HTML
        );
        assert_eq!(lookup("/studio/assets/studio.js").unwrap().content_type, JS);
        assert!(lookup("/portal/assets/playground.js")
            .unwrap()
            .body
            .contains("/v1/query"));
        assert!(lookup("/studio/index.html")
            .unwrap()
            .body
            .contains("data-tab=\"migrations\""));
    }

    #[test]
    fn unknown_and_traversal_paths_do_not_resolve() {
        assert!(lookup("/portal/nope.html").is_none());
        assert!(lookup("/portal/../Cargo.toml").is_none());
        assert!(lookup("/portalx").is_none());
        assert!(lookup("/v1/health").is_none());
        assert!(is_static_path("/portal/x"));
        assert!(!is_static_path("/portalx"));
    }
}
