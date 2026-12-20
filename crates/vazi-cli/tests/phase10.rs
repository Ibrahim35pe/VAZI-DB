//! Phase 10 integration tests: generated TypeScript/Python/Rust code is
//! compile-checked with the real toolchains (node type-stripping,
//! python3, rustc), and `vazi init` TypeScript/Python examples run
//! against a live server. Missing node/python3/rustc skips that leg
//! (they exist on the build machine; CI installs them).

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};

fn vazi_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_vazi"))
}

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .unwrap()
}

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("vazi-phase10-it-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn run(cmd: &mut Command) -> (bool, String) {
    match cmd.output() {
        Ok(output) => (
            output.status.success(),
            format!(
                "{}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            ),
        ),
        Err(e) => (false, e.to_string()),
    }
}

fn tool_available(name: &str) -> bool {
    Command::new(name)
        .arg("--version")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

fn seed_db(dir: &Path) {
    let (ok, out) = run(Command::new(vazi_bin()).args([
        "sql",
        &dir.display().to_string(),
        "CREATE TABLE users (id BIGINT PRIMARY KEY, name TEXT NOT NULL, \
         balance MONEY(USD), score DECIMAL(12,2), uid UUID, note TEXT)",
    ]));
    assert!(ok, "seed failed: {out}");
}

#[test]
fn generated_types_compile_in_tested_languages() {
    let dir = temp_dir("codegen");
    let db = dir.join("db");
    seed_db(&db);

    // TypeScript: node strips types; executing proves syntax + consts.
    if tool_available("node") {
        let out = dir.join("models.ts");
        let (ok, log) = run(Command::new(vazi_bin()).args([
            "generate",
            "types",
            &db.display().to_string(),
            "--lang",
            "typescript",
            "--revision",
            "1",
            "--out",
            &out.display().to_string(),
        ]));
        assert!(ok, "generate ts failed: {log}");
        let check = dir.join("check.ts");
        std::fs::write(
            &check,
            format!(
                "import {{ UsersFieldIds }} from {:?};\n\
                 const user = {{ id: 1n, name: 'Sara', balance: {{ minor: 1050n, currency: 'USD' }}, score: null, uid: null, note: null }};\n\
                 if (UsersFieldIds.id <= 0) throw new Error('field id');\n\
                 console.log('ts ok', user.name, UsersFieldIds.balance);\n",
                out.display().to_string()
            ),
        )
        .unwrap();
        let (ok, log) = run(Command::new("node").arg(&check));
        assert!(ok && log.contains("ts ok"), "node check failed: {log}");
    }

    // Python: import the generated module and instantiate the dataclass.
    if tool_available("python3") {
        let out = dir.join("models.py");
        let (ok, log) = run(Command::new(vazi_bin()).args([
            "generate",
            "types",
            &db.display().to_string(),
            "--lang",
            "python",
            "--revision",
            "1",
            "--out",
            &out.display().to_string(),
        ]));
        assert!(ok, "generate python failed: {log}");
        let script = format!(
            "import importlib.util, sys\n\
             spec = importlib.util.spec_from_file_location('models', {out:?})\n\
             m = importlib.util.module_from_spec(spec); sys.modules['models'] = m; spec.loader.exec_module(m)\n\
             u = m.Users(id=1, name='Sara', balance=m.VaziMoney(1050, 'USD'), score=None, uid=None, note=None)\n\
             assert m.USERS_FIELD_IDS['balance'] > 0\n\
             print('python ok', u.name)\n",
            out = out.display().to_string()
        );
        let (ok, log) = run(Command::new("python3").args(["-c", &script]));
        assert!(
            ok && log.contains("python ok"),
            "python check failed: {log}"
        );
    }

    // Rust: rustc as a library crate.
    if tool_available("rustc") {
        let out = dir.join("models.rs");
        let (ok, log) = run(Command::new(vazi_bin()).args([
            "generate",
            "types",
            &db.display().to_string(),
            "--lang",
            "rust",
            "--revision",
            "1",
            "--out",
            &out.display().to_string(),
        ]));
        assert!(ok, "generate rust failed: {log}");
        let (ok, log) = run(Command::new("rustc").args([
            "--edition",
            "2021",
            "--crate-type",
            "lib",
            &out.display().to_string(),
            "-o",
            &dir.join("libmodels.rlib").display().to_string(),
        ]));
        assert!(ok, "rustc check failed: {log}");
    }

    // Untested languages carry the label in generated output.
    for lang in ["go", "java", "kotlin", "php", "csharp", "swift", "dart"] {
        let (ok, log) = run(Command::new(vazi_bin()).args([
            "generate",
            "types",
            &db.display().to_string(),
            "--lang",
            lang,
            "--revision",
            "1",
        ]));
        assert!(ok, "generate {lang} failed: {log}");
        assert!(
            log.contains("UNTESTED-NO-TOOLCHAIN"),
            "{lang} output must be labelled"
        );
        assert!(log.contains("Users"), "{lang} output missing model");
    }
}

struct ServerGuard(Child);

impl Drop for ServerGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn init_examples_run_against_live_server() {
    if !tool_available("node") && !tool_available("python3") {
        return;
    }
    let dir = temp_dir("init-live");
    let data_dir = dir.join("data");
    // Bind ephemeral ports (0) and learn the real port from the
    // server's own `server_listening` log line. Probing a free port,
    // dropping the listener, and hoping the server wins the race to
    // rebind it is flaky under parallel tests: another process can
    // take the port, readiness then connects to *that* process, and
    // the example later gets ECONNREFUSED when it exits.
    let mut child = Command::new(vazi_bin())
        .args([
            "server",
            "start",
            "--data-dir",
            &data_dir.display().to_string(),
            "--host",
            "127.0.0.1",
            "--port",
            "0",
            "--http-port",
            "0",
            "--allow-anonymous",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::from(
            std::fs::File::create(dir.join("server.stderr.log")).unwrap(),
        ))
        .spawn()
        .unwrap();
    // Wait for the server to report its bound address.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let port = loop {
        if let Some(status) = child.try_wait().unwrap() {
            panic!(
                "server exited during startup with {status}: {}",
                std::fs::read_to_string(dir.join("server.stderr.log")).unwrap_or_default()
            );
        }
        let log = std::fs::read_to_string(dir.join("server.stderr.log")).unwrap_or_default();
        if let Some(port) = log
            .lines()
            .find(|line| line.contains("event=server_listening"))
            .and_then(|line| {
                line.split_whitespace()
                    .find_map(|field| field.strip_prefix("addr="))
            })
            .and_then(|addr| addr.rsplit(':').next())
            .and_then(|port| port.parse::<u16>().ok())
            .filter(|port| *port != 0)
        {
            break port;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "server did not report a listening address: {log}"
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    };
    let _server = ServerGuard(child);

    let sdk_root = repo_root().join("sdk");
    for language in ["typescript", "python"] {
        if language == "typescript" && !tool_available("node") {
            continue;
        }
        if language == "python" && !tool_available("python3") {
            continue;
        }
        let parent = dir.join(language);
        std::fs::create_dir_all(&parent).unwrap();
        let (ok, log) = run(Command::new(vazi_bin()).args([
            "init",
            "demo-app",
            "--language",
            language,
            "--dir",
            &parent.display().to_string(),
            "--sdk-path",
            &sdk_root.display().to_string(),
        ]));
        assert!(ok, "init {language} failed: {log}");
        let project = parent.join("demo-app");
        // Config validates.
        let (ok, log) = run(Command::new(vazi_bin()).args([
            "config",
            "validate",
            &project.join("vazi.yaml").display().to_string(),
        ]));
        assert!(ok, "config validate failed: {log}");

        let (ok, log) = if language == "typescript" {
            run(Command::new("node")
                .arg(project.join("src/main.js"))
                .env("VAZI_PORT", port.to_string())
                .env("VAZI_PASSWORD", "unused-anonymous"))
        } else {
            run(Command::new("python3")
                .arg(project.join("main.py"))
                .env("VAZI_PORT", port.to_string())
                .env("VAZI_PASSWORD", "unused-anonymous"))
        };
        assert!(
            ok && log.contains("connected database=") && log.contains("Ibrahim"),
            "{language} example failed against live server: {log}"
        );
    }
}

#[test]
fn init_framework_scaffolds_generate_and_parse() {
    // Phase C: vazi init --framework … for TS/Python. Generation +
    // syntax validation here; full live runs (npm/pip install + HTTP)
    // were verified manually in Phase C against a live server.
    let dir = temp_dir("init-frameworks");
    let sdk_root = repo_root().join("sdk");
    let cases: &[(&str, &str, &[&str])] = &[
        ("typescript", "express", &["package.json", "src/server.js"]),
        ("typescript", "fastify", &["package.json", "src/server.js"]),
        ("typescript", "drizzle", &["package.json", "src/main.js"]),
        ("python", "fastapi", &["requirements.txt", "app.py"]),
        ("python", "flask", &["requirements.txt", "app.py"]),
        ("python", "sqlalchemy", &["requirements.txt", "main.py"]),
        ("python", "django", &["requirements.txt", "main.py"]),
    ];
    for (language, framework, files) in cases {
        let parent = dir.join(format!("{language}-{framework}"));
        std::fs::create_dir_all(&parent).unwrap();
        let (ok, log) = run(Command::new(vazi_bin()).args([
            "init",
            "demo-app",
            "--language",
            language,
            "--framework",
            framework,
            "--dir",
            &parent.display().to_string(),
            "--sdk-path",
            &sdk_root.display().to_string(),
        ]));
        assert!(ok, "init {language}/{framework} failed: {log}");
        let project = parent.join("demo-app");
        for file in *files {
            assert!(
                project.join(file).exists(),
                "{language}/{framework}: missing {file}"
            );
        }
        // Syntax-check generated code with the real interpreters.
        if *language == "typescript" && tool_available("node") {
            let js = if *framework == "drizzle" {
                "src/main.js"
            } else {
                "src/server.js"
            };
            let (ok, log) = run(Command::new("node").arg("--check").arg(project.join(js)));
            assert!(ok, "node --check {framework}: {log}");
            let pkg = std::fs::read_to_string(project.join("package.json")).unwrap();
            assert!(pkg.contains("\"@vazi/database\""), "{pkg}");
        }
        if *language == "python" && tool_available("python3") {
            let py = if matches!(*framework, "fastapi" | "flask") {
                "app.py"
            } else {
                "main.py"
            };
            let (ok, log) = run(Command::new("python3")
                .args(["-m", "py_compile"])
                .arg(project.join(py)));
            assert!(ok, "py_compile {framework}: {log}");
        }
    }
    // Invalid combination is refused clearly.
    let (ok, log) = run(Command::new(vazi_bin()).args([
        "init",
        "demo-app",
        "--language",
        "rust",
        "--framework",
        "express",
        "--dir",
        &dir.display().to_string(),
    ]));
    assert!(!ok && log.contains("unsupported --framework"), "{log}");
}
