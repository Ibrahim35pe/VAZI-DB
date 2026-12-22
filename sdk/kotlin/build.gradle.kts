// UNTESTED-NO-TOOLCHAIN: never built (no Kotlin/Gradle here).
plugins {
    kotlin("jvm") version "1.9.24"
    `maven-publish`
}

group = "io.vazi"
version = "3.0.0"

repositories {
    mavenCentral()
}

dependencies {
    // FIX (static review, no Kotlin toolchain here): tasks.test uses the
    // JUnit Platform, so the JUnit 5 variant of kotlin-test plus the
    // Jupiter engine are required; plain kotlin("test") targets JUnit 4
    // and would leave the platform with no engine to run the tests.
    testImplementation(kotlin("test-junit5"))
    testImplementation("org.junit.jupiter:junit-jupiter:5.10.2")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

kotlin {
    jvmToolchain(17)
}

tasks.test {
    useJUnitPlatform()
}

// Maven Central publishing shape (NOT PUBLISHED). The release workflow
// only publishes when Ibrahim dispatches it with secrets configured;
// see packaging/PUBLISHING.md. Credentials come from the environment,
// never from this file.
publishing {
    publications {
        create<MavenPublication>("maven") {
            from(components["java"])
            groupId = "io.vazi"
            artifactId = "vazi-kotlin"
            version = project.version.toString()
            pom {
                name.set("Vazi DB Kotlin SDK")
                description.set("Vazi DB Kotlin client SDK over VZP/1 (UNTESTED-NO-TOOLCHAIN until CI runs it)")
                url.set("https://github.com/Ibrahim35pe/vazi")
                licenses {
                    license {
                        name.set("Apache License, Version 2.0")
                        url.set("https://www.apache.org/licenses/LICENSE-2.0.txt")
                    }
                }
                developers {
                    developer {
                        id.set("ibrahim")
                        name.set("Ibrahim")
                    }
                }
                scm {
                    connection.set("scm:git:https://github.com/Ibrahim35pe/vazi.git")
                    developerConnection.set("scm:git:https://github.com/Ibrahim35pe/vazi.git")
                    url.set("https://github.com/Ibrahim35pe/vazi")
                }
            }
        }
    }
    repositories {
        maven {
            name = "central"
            // Sonatype Central Portal OSSRH staging; exact endpoint is
            // confirmed by Ibrahim when he creates the namespace.
            url = uri("https://s01.oss.sonatype.org/service/local/staging/deploy/maven2/")
            credentials {
                username = System.getenv("MAVEN_USERNAME")
                password = System.getenv("MAVEN_PASSWORD")
            }
        }
    }
}
