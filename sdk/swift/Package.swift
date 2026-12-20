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
        .target(name: "Vazi"),
        .testTarget(name: "VaziTests", dependencies: ["Vazi"]),
    ]
)
