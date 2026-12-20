#!/usr/bin/env python3
"""Verify every Vazi DB manifest carries the same version.

Usage: python3 scripts/check-versions.py [--expect 0.1.0]

Without --expect, the expected version is read from the root
Cargo.toml [workspace.package] version. Exit code 1 (with a list of
mismatches) if any manifest disagrees. Stdlib only.

Note: the Swift SDK has no version field in Package.swift (SwiftPM
versions come from git tags), so it cannot be checked here; the tag
must match --expect at release time (see packaging/PUBLISHING.md).
"""
import argparse
import json
import re
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def read(rel):
    return (ROOT / rel).read_text(encoding="utf-8")


def toml_version(rel):
    data = tomllib.loads(read(rel))
    if "workspace" in data and "package" in data["workspace"]:
        return data["workspace"]["package"]["version"]
    pkg = data["package"]
    version = pkg["version"]
    if isinstance(version, dict):  # version.workspace = true
        return toml_version("Cargo.toml")
    return version


def json_version(rel):
    return json.loads(read(rel))["version"]


def regex_version(rel, pattern):
    m = re.search(pattern, read(rel))
    if not m:
        raise ValueError(f"no version found in {rel} with {pattern!r}")
    return m.group(1)


def collect():
    checks = []
    checks.append(("Cargo.toml (workspace)", toml_version("Cargo.toml")))
    for cargo in sorted(ROOT.glob("crates/*/Cargo.toml")) + [ROOT / "sdk/rust/Cargo.toml"]:
        rel = str(cargo.relative_to(ROOT))
        checks.append((rel, toml_version(rel)))
    checks.append(("examples/rust/Cargo.toml", toml_version("examples/rust/Cargo.toml")))
    checks.append(("fuzz/Cargo.toml", toml_version("fuzz/Cargo.toml")))
    for rel in [
        "sdk/typescript/package.json",
        "integrations/typescript/package.json",
        "integrations/typescript/prisma-adapter/package.json",
        "examples/demo-game/package.json",
        "examples/typescript/package.json",
        "tools/vscode-vazi/package.json",
        "sdk/php/composer.json",
    ]:
        checks.append((rel, json_version(rel)))
    checks.append(("sdk/python/pyproject.toml",
                   tomllib.loads(read("sdk/python/pyproject.toml"))["project"]["version"]))
    for rel in ["sdk/java/pom.xml", "drivers/jdbc/pom.xml"]:
        checks.append((rel, regex_version(rel, r"<artifactId>[^<]+</artifactId>\s*<version>([^<]+)</version>")))
    for rel in ["sdk/java/build.gradle.kts", "sdk/kotlin/build.gradle.kts"]:
        checks.append((rel, regex_version(rel, r'(?m)^version\s*=\s*"([^"]+)"')))
    checks.append(("sdk/dotnet/Vazi/Vazi.csproj",
                   regex_version("sdk/dotnet/Vazi/Vazi.csproj", r"<Version>([^<]+)</Version>")))
    checks.append(("sdk/dart/pubspec.yaml",
                   regex_version("sdk/dart/pubspec.yaml", r"(?m)^version:\s*(\S+)")))
    checks.append(("docs/openapi.yaml",
                   regex_version("docs/openapi.yaml", r"(?m)^\s+version:\s*(\S+)")))
    return checks


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--expect", help="expected version (default: root Cargo.toml)")
    args = parser.parse_args()
    checks = collect()
    expect = args.expect or checks[0][1]
    bad = [(name, v) for name, v in checks if v != expect]
    for name, version in checks:
        mark = "ok " if version == expect else "MISMATCH"
        print(f"[{mark}] {name}: {version}")
    if bad:
        print(f"\nFAIL: {len(bad)} manifest(s) do not say {expect}", file=sys.stderr)
        return 1
    print(f"\nOK: all {len(checks)} manifests say {expect} "
          "(Swift Package.swift has no version field; git tag must match)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
