import org.gradle.api.artifacts.component.ModuleComponentIdentifier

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
    compileOnly(libs.micrometer.core)

    implementation(platform(libs.awssdk.bom))
    implementation(libs.awssdk.s3)
    implementation(libs.awssdk.sts)
    implementation(libs.awssdk.url.connection.client)
    implementation(libs.awssdk.netty.nio.client)
    implementation(libs.reactive.streams)

    testImplementation(libs.kroxylicious.filter.test.support)
    testImplementation(libs.kroxylicious.integration.test.support)
    testRuntimeOnly(libs.kroxylicious.runtime)
    testRuntimeOnly(libs.kafka.broker)
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.micrometer.core)
    testRuntimeOnly(libs.junit.platform.launcher)
}

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(21)
    }
}

val loadTest = sourceSets.create("loadTest")

dependencies {
    "loadTestImplementation"(libs.kafka.clients)
    testImplementation(loadTest.output)
}

tasks.register<Jar>("loadTestJar") {
    group = "distribution"
    description = "Packages the load generator that deploy/loadtest/loadtest.sh runs on the Kafka image's classpath."
    archiveFileName = "load-generator.jar"
    destinationDirectory = layout.buildDirectory.dir("loadtest/lib")
    from(loadTest.output)
}

val pluginName = "claim-check"

val proxySupplied = configurations.create("proxySupplied") {
    isCanBeConsumed = false
    isCanBeResolved = true
}

dependencies {
    proxySupplied(platform(libs.kroxylicious.bom))
    proxySupplied(libs.kroxylicious.runtime)
}

/**
 * The proxy loads every plugin onto its own classpath without classloader isolation, so a library
 * that the proxy already supplies must not be bundled: a second copy at another version, such as
 * the Netty 4.1 that the AWS async HTTP client requests next to the proxy's Netty 4.2, is resolved
 * by classpath order. The set is taken from the dependency graph of kroxylicious-runtime and matched
 * by group and module, never by version. See docs/adr/0011-plugin-distribution-layout.md.
 *
 * The proxy image's libs/ directory holds more than that graph: modules listed in
 * modulesOnlyTheProxyImageSupplies are found by deploy/docker/check-classpath-overlap.sh, which
 * reports every class that the plugin directory repeats from a different JAR.
 */
val modulesOnlyTheProxyImageSupplies = setOf("commons-codec:commons-codec")

val proxySuppliedModules: Provider<Set<String>> = providers.provider {
    proxySupplied.incoming.resolutionResult.allComponents
        .mapNotNull { it.moduleVersion }
        .map { "${it.group}:${it.name}" }
        .toSet() + modulesOnlyTheProxyImageSupplies
}

val proxyNettyVersion: Provider<String> = providers.provider {
    proxySupplied.incoming.resolutionResult.allComponents
        .mapNotNull { it.moduleVersion }
        .first { it.group == "io.netty" && it.name == "netty-common" }
        .version
}

listOf(configurations.runtimeClasspath, configurations.testRuntimeClasspath).forEach { classpath ->
    classpath.configure {
        resolutionStrategy.eachDependency {
            if (requested.group == "io.netty") {
                useVersion(proxyNettyVersion.get())
                because("the proxy supplies Netty and the plugin shares its classpath")
            }
        }
    }
}

val pluginLibraries = configurations.runtimeClasspath.map { classpath ->
    classpath.incoming.artifactView {
        componentFilter { component ->
            component !is ModuleComponentIdentifier ||
                "${component.group}:${component.module}" !in proxySuppliedModules.get()
        }
    }.files
}

val pluginDirectory = layout.buildDirectory.dir("plugin/$pluginName")

val assemblePluginDirectory = tasks.register<Sync>("assemblePluginDirectory") {
    group = "distribution"
    description = "Assembles the plugin JAR and the libraries the proxy does not supply into one directory."
    from(tasks.jar)
    from(pluginLibraries)
    into(pluginDirectory)
}

val pluginZip = tasks.register<Zip>("pluginZip") {
    group = "distribution"
    description = "Packages the plugin directory so that unzipping it into classpath-plugins/ installs the plugin."
    archiveClassifier = "plugin"
    from(assemblePluginDirectory) {
        into(pluginName)
    }
}

tasks.assemble {
    dependsOn(pluginZip)
}

val kindE2eTag = "kind-e2e"
val proxyImageTag = "proxy-image"

tasks.named<Test>("test") {
    useJUnitPlatform {
        excludeTags(kindE2eTag, proxyImageTag)
    }
    dependsOn(assemblePluginDirectory, pluginZip)
    val jvmOptionVariables = setOf("JAVA_TOOL_OPTIONS", "JDK_JAVA_OPTIONS", "_JAVA_OPTIONS")
    environment.keys.removeIf { it.startsWith("AWS_") || it in jvmOptionVariables }
    val absentAwsFile = layout.buildDirectory.file("no-aws-settings").get().asFile.path
    environment("AWS_CONFIG_FILE", absentAwsFile)
    environment("AWS_SHARED_CREDENTIALS_FILE", absentAwsFile)
    systemProperty("claimcheck.pluginDirectory", pluginDirectory.get().asFile.path)
    systemProperty("claimcheck.pluginZip", pluginZip.get().archiveFile.get().asFile.path)
    systemProperty("claimcheck.pluginName", pluginName)
    systemProperty("claimcheck.deployDirectory", layout.projectDirectory.dir("deploy").asFile.path)
    inputs.dir("deploy").withPropertyName("deployDirectory").withPathSensitivity(PathSensitivity.RELATIVE)
}

val kindClusterName = providers.environmentVariable("CLUSTER_NAME").orElse("claim-check")
val kindKubeconfig = providers.environmentVariable("KUBECONFIG_FILE")
    .orElse(layout.buildDirectory.file("kind/kubeconfig").map { it.asFile.path })

tasks.register<Test>("e2eKind") {
    group = "verification"
    description = "Runs the end-to-end scenarios against the kind cluster that deploy/kind/up.sh created. Not part of check."
    testClassesDirs = sourceSets["test"].output.classesDirs
    classpath = sourceSets["test"].runtimeClasspath
    useJUnitPlatform {
        includeTags(kindE2eTag)
    }
    systemProperty("claimcheck.e2e.kubeconfig", kindKubeconfig.get())
    systemProperty("claimcheck.e2e.context", "kind-" + kindClusterName.get())
    systemProperty("jdk.net.hosts.file", layout.projectDirectory.file("deploy/kind/e2e.hosts").asFile.path)
    inputs.dir("deploy/kind").withPropertyName("kindManifests").withPathSensitivity(PathSensitivity.RELATIVE)
    outputs.upToDateWhen { false }
    testLogging {
        events("passed", "failed")
        exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
    }
}

tasks.register<Test>("e2eImage") {
    group = "verification"
    description = "Builds the proxy image and runs it in containers with Kafka and LocalStack. Needs Docker. Not part of check."
    dependsOn(assemblePluginDirectory)
    testClassesDirs = sourceSets["test"].output.classesDirs
    classpath = sourceSets["test"].runtimeClasspath
    useJUnitPlatform {
        includeTags(proxyImageTag)
    }
    systemProperty("claimcheck.pluginDirectory", pluginDirectory.get().asFile.path)
    systemProperty("claimcheck.deployDirectory", layout.projectDirectory.dir("deploy").asFile.path)
    outputs.upToDateWhen { false }
    testLogging {
        events("passed", "failed")
        exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
    }
}
