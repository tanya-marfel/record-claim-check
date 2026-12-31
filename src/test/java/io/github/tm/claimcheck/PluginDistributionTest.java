/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.jar.JarFile;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.netty.util.Version;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies the plugin distribution that {@code assemblePluginDirectory} and {@code pluginZip} build,
 * because the proxy loads every plugin onto one shared classpath (ADR 0011) and a wrong library in
 * it fails the proxy at runtime, not at build time.
 */
class PluginDistributionTest {

    private static final String PLUGIN_JAR = "record-claim-check.jar";
    private static final Pattern NETTY_JAR_WITH_RELEASE_VERSION = Pattern.compile("netty-.+-(\\d+\\.\\d+\\.\\d+\\.Final)\\.jar");

    private static Path directory;
    private static Path zip;
    private static String pluginName;
    private static Map<String, Set<String>> entriesByJar;

    @BeforeAll
    static void locateTheDistributionThatGradleBuilt() throws IOException {
        directory = Path.of(requiredProperty("claimcheck.pluginDirectory"));
        zip = Path.of(requiredProperty("claimcheck.pluginZip"));
        pluginName = requiredProperty("claimcheck.pluginName");
        entriesByJar = readEntriesOfEveryJarIn(directory);
    }

    @Test
    void theZipUnpacksIntoOneDirectoryNamedAfterThePlugin() throws IOException {
        try (var zipFile = new ZipFile(zip.toFile())) {
            var zipped = zipFile.stream()
                    .filter(entry -> !entry.isDirectory())
                    .map(ZipEntry::getName)
                    .collect(Collectors.toSet());
            var expected = entriesByJar.keySet().stream()
                    .map(jar -> pluginName + "/" + jar)
                    .collect(Collectors.toSet());

            assertEquals(expected, zipped,
                    "classpath-plugins/ takes one subdirectory per plugin, so the zip must hold exactly the "
                            + "plugin directory's JARs under a single top-level directory");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "META-INF/services/io.kroxylicious.proxy.filter.FilterFactory",
            "META-INF/services/io.github.tm.claimcheck.spi.MappingSourceFactory",
            "META-INF/services/io.github.tm.claimcheck.spi.ObjectStoreFactory",
            "software/amazon/awssdk/global/handlers/execution.interceptors"
    })
    void everyRegistrationNamesAClassThePluginJarContains(String registrationPath) throws IOException {
        try (var jar = new JarFile(directory.resolve(PLUGIN_JAR).toFile())) {
            var registration = jar.getEntry(registrationPath);
            assertNotNull(registration, registrationPath + " must be in the plugin JAR, or the proxy cannot "
                    + "discover a plugin and the AWS SDK does not load the guard against plaintext requests");

            var implementations = new String(jar.getInputStream(registration).readAllBytes(), UTF_8)
                    .lines()
                    .map(String::strip)
                    .filter(line -> !line.isEmpty() && !line.startsWith("#"))
                    .toList();

            assertFalse(implementations.isEmpty(), registrationPath + " must name at least one implementation");
            for (var implementation : implementations) {
                assertNotNull(jar.getEntry(implementation.replace('.', '/') + ".class"),
                        implementation + " is registered in " + registrationPath + " but is not in the plugin JAR");
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "org/slf4j/",
            "org/apache/kafka/",
            "com/fasterxml/jackson/",
            "io/micrometer/",
            "org/apache/commons/codec/",
            "io/kroxylicious/proxy/",
            "io/netty/util/",
            "io/netty/buffer/",
            "io/netty/channel/",
            "io/netty/handler/ssl/",
            "io/netty/handler/codec/http/"
    })
    void noJarBundlesALibraryThatTheProxySupplies(String packagePrefix) {
        var offenders = entriesByJar.entrySet().stream()
                .filter(jar -> jar.getValue().stream().anyMatch(entry -> entry.startsWith(packagePrefix)))
                .map(Map.Entry::getKey)
                .toList();

        assertTrue(offenders.isEmpty(),
                "the proxy loads plugins onto its own classpath without isolation, so a second copy of "
                        + packagePrefix + " in " + offenders + " would be picked or ignored by classpath order");
    }

    @Test
    void everyBundledNettyModuleIsTheVersionTheProxyRuns() {
        var proxyNettyVersion = Version.identify().get("netty-common").artifactVersion();

        var nettyVersionsByJar = entriesByJar.keySet().stream()
                .map(NETTY_JAR_WITH_RELEASE_VERSION::matcher)
                .filter(Matcher::matches)
                .collect(Collectors.toMap(matcher -> matcher.group(), matcher -> matcher.group(1)));

        assertFalse(nettyVersionsByJar.isEmpty(),
                "the AWS async HTTP client needs Netty modules the proxy does not supply, such as HTTP/2");
        nettyVersionsByJar.forEach((jar, version) -> assertEquals(proxyNettyVersion, version,
                jar + " must match the Netty the proxy supplies, or two Netty versions share one classpath"));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "software/amazon/awssdk/services/s3/S3AsyncClient.class",
            "software/amazon/awssdk/services/sts/StsClient.class",
            "software/amazon/awssdk/http/nio/netty/NettyNioAsyncHttpClient.class",
            "software/amazon/awssdk/http/urlconnection/UrlConnectionHttpClient.class",
            "io/netty/handler/codec/http2/Http2Connection.class",
            "org/reactivestreams/Subscriber.class",
            "io/kroxylicious/kafka/transform/RecordStream.class"
    })
    void theDistributionBundlesWhatTheProxyDoesNotSupply(String requiredEntry) {
        var bundled = entriesByJar.values().stream().anyMatch(entries -> entries.contains(requiredEntry));

        assertTrue(bundled,
                requiredEntry + " is not supplied by the proxy, so it must be in the distribution");
    }

    private static String requiredProperty(String name) {
        var value = System.getProperty(name);
        assertNotNull(value, name + " is set by the Gradle test task; run this test through Gradle");
        return value;
    }

    private static Map<String, Set<String>> readEntriesOfEveryJarIn(Path pluginDirectory) throws IOException {
        var entries = new HashMap<String, Set<String>>();
        try (var jars = Files.list(pluginDirectory)) {
            for (var jarPath : jars.filter(path -> path.toString().endsWith(".jar")).toList()) {
                try (var jar = new JarFile(jarPath.toFile())) {
                    entries.put(jarPath.getFileName().toString(), jar.stream()
                            .map(ZipEntry::getName)
                            .collect(Collectors.toSet()));
                }
            }
        }
        assertFalse(entries.isEmpty(), "the plugin directory must hold the plugin JAR and its libraries");
        return entries;
    }
}
