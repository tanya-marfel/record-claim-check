# Plugin distribution layout

Date: 2026-12-19

## Status

Accepted

## Context

[ADR 0010](0010-pluggable-mapping-source-and-object-store.md) left open how the plugin JAR and its dependencies reach
the proxy. The Kroxylicious 0.25.0 developer guide
([Deploying filters](https://kroxylicious.io/documentation/0.25.0/html/developer-guide/)) says:

- Third-party JARs are deployed in `classpath-plugins/<plugin-name>/` under the proxy installation directory, one
  subdirectory per plugin, and the proxy finds the plugins through `ServiceLoader`.
- Loading plugins from that directory is an Alpha feature that may change or be removed without warning.
- There is no classloader isolation. Every plugin shares one classpath with the proxy, and when two copies of a library
  are present the classpath order decides which one is used. The guide recommends shading or relocating a plugin's
  dependencies.

The proxy's dependency graph, taken from `kroxylicious-runtime` 0.25.0, includes Netty 4.2.18, Jackson 2.22.3, SLF4J
2.0.20, `kafka-clients`, and the Kafka compression libraries. This plugin's own graph disagreed on one of them. The AWS
`netty-nio-client` 2.33.0 requests Netty 4.1.124, and on the plugin's runtime classpath every Netty module resolved to
4.1.124. On the test classpath, where the proxy's test support adds Netty 4.2.18, the modules the proxy uses resolved to
4.2.18 while `netty-codec` and `netty-codec-http2`, which the proxy does not use, stayed at 4.1.124, so the suites ran
on a mix of two versions. Shipping either result to a shared classpath would put a second Netty version into the proxy.

## Decision

The distribution is one directory, `claim-check/`, holding the plugin JAR and the libraries the proxy does not supply.
`./gradlew pluginZip` packages it as `build/distributions/record-claim-check-plugin.zip`, whose only top-level directory
is `claim-check/`, so unzipping it into `classpath-plugins/` installs the plugin.

- **A library the proxy supplies is not bundled.** The set comes from the dependency graph of `kroxylicious-runtime`,
  held in a build-only `proxySupplied` configuration, and is matched by group and module, never by version. The proxy's
  copy is the one that runs, so a hand-kept list cannot drift when Kroxylicious is upgraded.
- **Netty is aligned, not relocated.** Every `io.netty` module the plugin resolves is forced to the version of
  `netty-common` in the proxy's graph. A module the proxy does not supply but the AWS client needs, such as
  `netty-codec-http2`, is bundled at that same version. The test classpath is forced the same way, so the LocalStack and
  in-VM Kafka suites run against one Netty version.
- **The proxy image's `libs/` is the authority for what the proxy supplies.** `modulesOnlyTheProxyImageSupplies` in
  `build.gradle.kts` lists what `libs/` holds beyond the graph: `commons-codec`, which the image ships at 1.19.0 and the
  AWS SDK's Apache HTTP client would otherwise bring at 1.17.1. `deploy/docker/check-classpath-overlap.sh` reports every
  class that the plugin directory repeats from a different JAR in the image.
- **The image layers the distribution onto the proxy image.** `deploy/docker/Dockerfile` copies the plugin directory
  into `/opt/kroxylicious/classpath-plugins/claim-check/` of the pinned `quay.io/kroxylicious/proxy:0.25.0`.
- **The layout is verified in `./gradlew check`.** `PluginDistributionTest` checks that the zip holds only the plugin
  directory's JARs under one directory, that each of the three `META-INF/services` registrations exists and names a
  class in the plugin JAR, that no JAR bundles any of a listed set of packages the proxy supplies, that every bundled Netty module matches the
  Netty version in the test runtime, and that what the proxy does not supply is present.

Rejected:

- **Relocating Netty into the plugin.** It would give the plugin a private Netty, but Netty's native transport libraries
  and class-name strings need extra handling when relocated, it keeps two Netty copies in one JVM, and aligning versions
  removes the conflict without it. This was not tried.
- **Excluding every `io.netty` module.** It assumes the proxy ships HTTP/2 and the legacy codec module. The proxy's
  dependency graph shows neither.

## Consequences

The plugin's Netty version follows the proxy's when `kroxylicious-bom` is upgraded. If the proxy moves to a Netty
release that the AWS SDK's async client does not work with, the plugin no longer runs and this decision needs
revisiting. Upgrading therefore requires `./gradlew check`, which includes the LocalStack suite, and the test fails when
a bundled Netty module differs from the proxy's.

Libraries the AWS SDK modules bring by default and this plugin does not use, such as the Apache HTTP client, are
bundled. Trimming them is separate work.

Checked against `quay.io/kroxylicious/proxy:0.25.0` (arm64) on 2026-12-19:

- The installation directory is `/opt/kroxylicious`. `kroxylicious-start.sh` puts `libs/*` on the classpath first, then
  `classpath-plugins/<directory>/*` for each subdirectory, so the proxy's copy of a class wins over a plugin's. It logs
  the Alpha warning when it finds a plugin directory.
- `libs/` holds Netty 4.2.18.Final. It holds none of `netty-codec`, `netty-codec-http2`, `netty-codec-marshalling`, or
  `netty-codec-protobuf`, so the distribution has to bundle them.
- Every module in `kroxylicious-runtime`'s resolved graph appears in `libs/`, apart from `error_prone_annotations`, a
  compile-time annotation library.
- `libs/` also holds `commons-codec` 1.19.0, which that graph does not list, and `kroxylicious-kafka-message-tools`
  0.25.0, the same JAR the distribution bundles. The check script found no other duplicated class.
- An image built from the distribution starts, loads the plugin, initializes the `ClaimCheck` filter, serves the virtual
  cluster, and answers `/livez` with 200 in about four seconds. With the mapping file missing, startup fails and the
  plugin's own `MappingSourceException` is the cause. The same proxy image without the plugin logs the same Micrometer
  duplicate-gauge warning, so that warning is not the plugin's.
- In a kind cluster built from `deploy/kind`, the proxy image ran beside a single-node Kafka and LocalStack. Through the
  proxy, three values of 1,024, 1,025, and 5,000 bytes with a 1,024-byte threshold were produced and read back
  unchanged. The broker held two `KRC1` envelopes and the 1,024-byte value inline, and the bucket held exactly the two
  offloaded values under their SHA-256 keys. The AWS client was built and used inside the real proxy on arm64 Linux, and
  `deploy/kind/smoke.sh` repeats the check. `./gradlew e2eKind` then drove the same cluster with real Kafka clients. A 5
  MiB value was restored through the proxy while the broker held only its envelope. With LocalStack stopped, a produce
  timed out and left nothing on the broker, and a consumer retried without an application error and received the value
  once the store was back. A missing, altered, or truncated object, a malformed envelope, and an envelope naming an
  unknown storage ID were never returned as values, and a changed mappings ConfigMap took effect without a restart.

Not verified:

- **First-use and shutdown cost in a deployment.** [The measurement runbook](../guides/measuring-accepted-risks.md) was
  rehearsed once in the kind environment, which showed the first client being built on a Netty event loop and other
  connections waiting for it, but one laptop sample under a one-CPU limit says nothing about a deployment. Which Netty
  transport the AWS client used is not known.
- **amd64.** Only the arm64 image was run.
- **The Alpha status of `classpath-plugins/`.** If the feature changes, the fallback is to put the same JARs on the
  proxy's classpath directly.

The 0.25.0 Proxy Guide describes registering Micrometer metrics on the global registry
([Using Micrometer with filters](https://kroxylicious.io/documentation/0.25.0/html/kroxylicious-proxy/)).

## Amendment 2026-12-31

The plugin now publishes [metrics](../filter.md#metrics) that way. `micrometer-core` is a library the proxy supplies, so
it is declared `compileOnly` at the version in the proxy's graph, 1.17.1, and is not bundled. The proxy adds its
Prometheus registry to Micrometer's global registry at startup, and `ClaimCheckFilterIntegrationTest` checks that the
filter's series are served from the proxy's `/metrics` endpoint. `PluginDistributionTest` fails if a bundled JAR holds a
Micrometer class.
