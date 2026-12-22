# Publishing status: crates.io PUBLISHED (17/17 v0.1.0, 2026-12-21) — other registries pending

**All 17 Rust crates v0.1.0 are published on crates.io (2026-12-21).**
Every other package below is configuration-ready only. Publishing is
Ibrahim's deliberate, account-by-account step; this file is the
exact checklist. CI/release automation is described in
`docs/CI.md`; registry jobs in `.github/workflows/release.yml` are
gated (manual dispatch on a `v*` tag + `publish_registries=true` +
protected `release` environment + secrets) and fail closed.

Before ANY publish:
- [ ] Trademark/name check for "VAZI" (see
      `docs/TRADEMARK_PRELIMINARY.md` — preliminary only, not legal
      clearance) and per-registry name availability below.
- [ ] CI green on Ibrahim's repo, including the seven SDKs, JDBC,
      ODBC compile, and the Docker job (all first-run there).
- [ ] `python3 scripts/check-versions.py --expect <version>` passes;
      tag `v<version>` pushed; draft GitHub Release reviewed.
- [ ] GitHub repo settings: create `release` environment with
      required reviewers; add the secrets named per registry below.

| channel | package name (planned) | status |
|---|---|---|
| crates.io | all 17 vazi-* crates incl. vazi-server, vazi-rs, vazi-cli | **PUBLISHED v0.1.0 (2026-12-21)** |
| npm | @vazi/database (sdk/typescript) | NOT PUBLISHED |
| PyPI | vazi-python (sdk/python) | NOT PUBLISHED |
| Go modules | github.com/Ibrahim35pe/vazi/sdk/go | NOT PUBLISHED (UNTESTED-NO-TOOLCHAIN until CI) |
| Maven Central | io.vazi:vazi-java, io.vazi:vazi-kotlin, com.vazi:vazi-jdbc | NOT PUBLISHED (UNTESTED-NO-TOOLCHAIN until CI) |
| Packagist | vazi/vazi-php (sdk/php) | NOT PUBLISHED (UNTESTED-NO-TOOLCHAIN until CI) |
| NuGet | Vazi.Database (sdk/dotnet) | NOT PUBLISHED (UNTESTED-NO-TOOLCHAIN until CI) |
| pub.dev | vazi (sdk/dart) | NOT PUBLISHED (UNTESTED-NO-TOOLCHAIN until CI) |
| SwiftPM | Vazi (sdk/swift) | NOT PUBLISHED (UNTESTED-NO-TOOLCHAIN until CI) |
| Docker GHCR / Hub | ghcr.io/ibrahim35pe/vazi | NOT PUBLISHED (image UNBUILT until CI) |
| VS Code Marketplace | vazi-db.vazi-vscode (tools/vscode-vazi) | NOT PUBLISHED (never loaded in a real VS Code host) |

## Per-registry: Ibrahim's remaining steps

### crates.io
- [ ] Create crates.io account (GitHub login), verify email.
- [ ] Check each crate name is free: vazi-core, vazi-types,
      vazi-crypto, vazi-wal, vazi-storage, vazi-catalog,
      vazi-transform, vazi-schema, vazi-txn, vazi-sql,
      vazi-protocol, vazi-server, vazi-cli, vazi-rs.
- [ ] Create API token (publish scope), add GitHub secret
      `CARGO_REGISTRY_TOKEN`.
- [ ] Dispatch release workflow with publish_registries=true
      (publishes in dependency order with index-propagation retries).
- Note: crate versions are permanent; a bad 0.1.0 can only be
  yanked, not deleted. Dry-run locally first:
  `cargo package --list -p vazi-core`.

### npm (@vazi/database)
- [ ] Create npm account; create the `@vazi` organization (scoped
      public packages need the org/scope to exist and be yours) —
      check `@vazi` availability first; if taken, rename scope
      everywhere (package.json, integrations, demo-game, docs).
- [ ] Create granular access token (publish, @vazi scope), add
      GitHub secret `NPM_TOKEN`.
- [ ] `npm pack --dry-run` in sdk/typescript to eyeball contents.

### PyPI (vazi-python)
- [ ] Create PyPI account, enable 2FA (required for publishing).
- [ ] Check `vazi-python` name availability.
- [ ] Create API token (project-scoped after first upload; account
      scoped for the first), add GitHub secret `PYPI_API_TOKEN`.
      Or configure Trusted Publishing for this repo/workflow/
      environment and remove the token check in release.yml.

### Maven Central (io.vazi / com.vazi)
- [ ] Create Sonatype Central Portal account.
- [ ] Claim namespaces `io.vazi` and `com.vazi` — requires proving
      control of the `vazi.io` / `vazi.com` domains (DNS TXT
      record). **If Ibrahim does not own those domains, the groupIds
      must change** (e.g. `io.github.ibrahim35pe`) in sdk/java,
      sdk/kotlin, drivers/jdbc before publishing. Decide first.
- [ ] Generate GPG key pair, publish public key to a keyserver.
- [ ] Add GitHub secrets `MAVEN_USERNAME`, `MAVEN_PASSWORD`
      (Central Portal token), `GPG_PRIVATE_KEY`, `GPG_PASSPHRASE`.
- [ ] Confirm the exact Central Portal deploy endpoint/plugin in
      release.yml + sdk/kotlin publishing block at namespace setup
      time (current config is the standard OSSRH shape, unproven).

### NuGet (Vazi.Database)
- [ ] Create nuget.org account (Microsoft/GitHub login).
- [ ] Check `Vazi.Database` ID availability; consider ID prefix
      reservation for `Vazi.*` after first publish.
- [ ] Create API key (push, Vazi.* glob), add GitHub secret
      `NUGET_API_KEY`.

### Packagist (vazi/vazi-php)
- [ ] Create Packagist account (GitHub login).
- [ ] Check vendor name `vazi` availability.
- [ ] Submit the GitHub repo URL; Packagist reads
      `sdk/php/composer.json` — NOTE: Packagist expects composer.json
      at the repo root or a dedicated repo. Options: split sdk/php
      into its own repo (subtree split), or submit and verify it
      picks the sub-directory (it generally does not). Ibrahim's
      call; nothing to push from CI either way.
- [ ] Enable the GitHub service hook / Packagist auto-update app so
      new tags index automatically. Version comes from git tags
      (composer.json `version` field is ignored by Packagist).

### pub.dev (vazi)
- [ ] Create pub.dev account (Google account), verify publisher.
- [ ] Check package name `vazi` availability (short names are
      often taken; fallback e.g. `vazi_database` — rename in
      pubspec.yaml + imports in test/example).
- [ ] `dart pub publish --dry-run` in sdk/dart; fix any warnings
      (description length, LICENSE, topics already set).
- [ ] For CI publish: add GitHub secret `PUB_CREDENTIALS`
      (contents of ~/.config/dart/pub-credentials.json after a local
      `dart pub login`), or publish manually from a machine with
      Dart. Automated publishing via GitHub OIDC is also supported
      by pub.dev — configure in pub.dev admin if preferred.

### Go modules (github.com/Ibrahim35pe/vazi/sdk/go)
- [ ] No account needed. The module is the sub-directory `sdk/go`,
      so releases need sub-directory tags: `sdk/go/v3.0.0`
      (`git tag sdk/go/v3.0.0 && git push origin sdk/go/v3.0.0`).
      A plain `v3.0.0` tag does NOT version the Go module.
- [ ] After tagging, `go list -m github.com/Ibrahim35pe/vazi/sdk/go@v3.0.0`
      from a scratch module to confirm the proxy indexes it.

### SwiftPM (Vazi)
- [ ] No registry/account. Problem: `Package.swift` lives in
      `sdk/swift/`, and SwiftPM requires the manifest at the repo
      root for remote dependencies. Options: (a) mirror sdk/swift to
      a dedicated repo (e.g. Ibrahim35pe/vazi-swift) and tag it, or
      (b) add a root Package.swift (changes repo layout for every
      other consumer). Ibrahim's call; until then consumers can use
      a local path dependency only.

### Docker (GHCR first; Docker Hub optional)
- [ ] GHCR: no extra account — the gated release job pushes
      `ghcr.io/ibrahim35pe/vazi:<tag>` + `:latest` with the
      built-in GITHUB_TOKEN (packages: write). After first push, set
      the package visibility to public in GitHub package settings.
- [ ] Docker Hub (optional): create account + `vazi` namespace
      check, access token, add a login/push step + secrets
      `DOCKERHUB_USERNAME`/`DOCKERHUB_TOKEN` (not wired yet).
- [ ] Image is UNBUILT until the CI docker job passes.

### VS Code Marketplace (vazi-db.vazi-vscode)
- [ ] Create Azure DevOps organization + Marketplace publisher
      `vazi-db` (check ID availability; must match `publisher` in
      tools/vscode-vazi/package.json).
- [ ] Create Personal Access Token (Marketplace: Manage scope),
      add GitHub secret `VSCE_PAT`.
- [ ] Load the extension in a real VS Code host first (never done;
      only vsce-packaged/validated locally).

## Secrets summary (GitHub repo → Settings → Secrets)

`CARGO_REGISTRY_TOKEN`, `NPM_TOKEN`, `PYPI_API_TOKEN`,
`MAVEN_USERNAME`, `MAVEN_PASSWORD`, `GPG_PRIVATE_KEY`,
`GPG_PASSPHRASE`, `NUGET_API_KEY`, `PUB_CREDENTIALS`, `VSCE_PAT`.
GHCR uses the built-in `GITHUB_TOKEN`. Go/Packagist/SwiftPM need no
secrets (repo/tag based). Never commit any of these; the release
workflow fails closed when a needed secret is absent.

Release artifacts in `dist/` are local builds with `SHA256SUMS`;
see docs/RELEASE_NOTES_v0.1.0.md.
