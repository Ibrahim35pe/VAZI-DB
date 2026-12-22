// swift-tools-version: 5.9
// UNTESTED-NO-TOOLCHAIN: never built (no Swift toolchain here).
import PackageDescription

let package = Package(
    name: "Vazi",
    // NOT PUBLISHED. SwiftPM has no central registry and no version
    // field here: consumers pin a git tag. Because this manifest lives
    // in sdk/swift/ (not the repo root), publishing needs either a
    // dedicated mirror repo or a root Package.swift - Ibrahim's call,
    // see packaging/PUBLISHING.md.
    platforms: [
        .macOS(.v12),
        .iOS(.v15),
    ],
    products: [
        .library(name: "Vazi", targets: ["Vazi"])
    ],
    targets: [
        // OpenSSL bindings for the TLS transport on Linux only;
        // Apple platforms use Network + Security and never link
        // this target. Build-time headers: libssl-dev (Debian/
        // Ubuntu) via pkg-config "openssl".
        .systemLibrary(
            name: "CVaziOpenSSL",
            path: "Sources/CVaziOpenSSL",
            pkgConfig: "openssl",
            providers: [
                .apt(["libssl-dev"]),
                .brew(["openssl@3"]),
            ]),
        .target(
            name: "Vazi",
            dependencies: [
                .byName(
                    name: "CVaziOpenSSL",
                    condition: .when(platforms: [.linux])),
            ]),
        .testTarget(
            name: "VaziTests",
            dependencies: [
                "Vazi",
                .byName(
                    name: "CVaziOpenSSL",
                    condition: .when(platforms: [.linux])),
            ]),
    ]
)
