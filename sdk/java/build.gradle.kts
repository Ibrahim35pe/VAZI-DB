// UNTESTED-NO-TOOLCHAIN: never built (no Java/Gradle here).
plugins {
    java
    `maven-publish`
}

group = "io.vazi"
version = "3.0.0"

java {
    toolchain {
        languageVersion.set(JavaLanguageVersion.of(17))
    }
}

repositories {
    mavenCentral()
}

dependencies {
    testImplementation("org.junit.jupiter:junit-jupiter:5.10.2")
}

tasks.test {
    useJUnitPlatform()
}

// Maven Central publishing shape (NOT PUBLISHED); pom.xml is the
// primary build. See packaging/PUBLISHING.md.
publishing {
    publications {
        create<MavenPublication>("maven") {
            from(components["java"])
            groupId = "io.vazi"
            artifactId = "vazi-java"
            version = project.version.toString()
            pom {
                name.set("Vazi DB Java SDK")
                description.set("Vazi DB Java client SDK over VZP/1 (UNTESTED-NO-TOOLCHAIN until CI runs it)")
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
}
