import org.jetbrains.kotlin.gradle.dsl.JvmTarget
import org.springframework.boot.gradle.plugin.SpringBootPlugin

plugins {
    kotlin("jvm") version "2.4.21"
    kotlin("plugin.spring") version "2.4.21"
    id("org.springframework.boot") version "4.2.0"
}

group = "demo"
version = "0.1.0"

java {
    // Compile for 21 so it builds on a local JDK 21; the Docker image runs on JDK 25.
    sourceCompatibility = JavaVersion.VERSION_21
    targetCompatibility = JavaVersion.VERSION_21
}

kotlin {
    compilerOptions {
        jvmTarget = JvmTarget.JVM_21
        freeCompilerArgs.addAll("-Xjsr305=strict")
    }
}

repositories {
    mavenCentral()
}

dependencies {
    implementation(platform(SpringBootPlugin.BOM_COORDINATES))
    implementation("org.springframework.boot:spring-boot-starter-webmvc")
    implementation("tools.jackson.module:jackson-module-kotlin")
    implementation("org.jetbrains.kotlin:kotlin-reflect")
    // Database access: JDBI on a plain HikariCP pool (no Spring JDBC / transaction support).
    implementation(platform("org.jdbi:jdbi3-bom:3.55.0"))
    implementation("org.jdbi:jdbi3-core")
    implementation("com.zaxxer:HikariCP")
    // Compile-time too: the subscriber uses PGConnection.getNotifications for LISTEN.
    implementation("org.postgresql:postgresql")

    testImplementation(platform(SpringBootPlugin.BOM_COORDINATES))
    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.bootJar {
    archiveFileName = "chat-server.jar"
}

tasks.test {
    useJUnitPlatform { excludeTags("load") }
}

/**
 * Load scenario against a running deployment (by default the docker compose stack behind nginx).
 *   ./gradlew loadTest -Dchat.baseUrl=http://localhost:8080 -Dchat.clients=2000 -Dchat.messages=50
 */
tasks.register<Test>("loadTest") {
    description = "Runs the SSE load scenario against a running deployment."
    group = "verification"
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    useJUnitPlatform { includeTags("load") }
    outputs.upToDateWhen { false }
    testLogging {
        showStandardStreams = true
        events("passed", "failed")
        exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
    }
    System.getProperties()
        .filterKeys { it.toString().startsWith("chat.") }
        .forEach { (k, v) -> systemProperty(k.toString(), v) }
}
