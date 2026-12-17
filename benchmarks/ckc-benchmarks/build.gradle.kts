val withBenchmarks = providers.gradleProperty("withBenchmarks").map { it.toBoolean() }.getOrElse(false)

tasks.configureEach {
    if (!withBenchmarks) {
        enabled = false
    }
}

plugins {
    kotlin("jvm")
    `java-test-fixtures`
    id("me.champeau.jmh") version "0.7.3"
}

kotlin {
    jvmToolchain(21)
}

dependencies {
    implementation(project(":ckc-core"))
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.9.0")

    testImplementation(kotlin("test-junit5"))
    testFixturesImplementation(kotlin("test-junit5"))
    testFixturesImplementation("com.github.luben:zstd-jni:1.5.6-9")
    testFixturesImplementation("org.lz4:lz4-java:1.8.0")

    testImplementation(testFixtures(project(":ckc-core")))

    val jmhVersion = "1.37"
    jmhImplementation("org.openjdk.jmh:jmh-core:$jmhVersion")
    jmhAnnotationProcessor("org.openjdk.jmh:jmh-generator-annprocess:$jmhVersion")

    jmhImplementation(sourceSets.testFixtures.get().output)
    jmhImplementation("com.github.luben:zstd-jni:1.5.6-9")
    jmhImplementation("org.lz4:lz4-java:1.8.0")
}

tasks.test {
    useJUnitPlatform()

    testLogging {
        events("PASSED", "FAILED", "SKIPPED")
        showExceptions = true
        showCauses = true
        showStackTraces = true
    }
}
