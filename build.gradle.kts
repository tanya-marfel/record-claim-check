plugins {
    `java-library`
}

group = "io.github.tm"

repositories {
    mavenCentral()
}

dependencies {
    implementation(platform(libs.kroxylicious.bom))
    compileOnly(libs.kroxylicious.api)
    compileOnly(libs.kafka.clients)
    implementation(libs.kroxylicious.kafka.message.tools)
    compileOnly(libs.jackson.dataformat.yaml)

    implementation(platform(libs.awssdk.bom))
    implementation(libs.awssdk.s3)
    implementation(libs.awssdk.sts)
    implementation(libs.awssdk.url.connection.client)
    implementation(libs.awssdk.netty.nio.client)
    // Reactive Streams types appear in the SDK's streaming response API; declared
    // explicitly because the store subscribes to response bodies itself.
    implementation(libs.reactive.streams)

    testImplementation(libs.kroxylicious.filter.test.support)
    testImplementation(libs.kroxylicious.integration.test.support)
    testRuntimeOnly(libs.kroxylicious.runtime)
    testRuntimeOnly(libs.kafka.broker)
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.platform.launcher)
}

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(21)
    }
}

tasks.named<Test>("test") {
    useJUnitPlatform()
}
