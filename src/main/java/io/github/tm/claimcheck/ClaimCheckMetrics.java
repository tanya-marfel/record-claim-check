/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck;

import java.time.Duration;
import java.util.Collection;
import java.util.EnumMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Stream;

import io.kroxylicious.kafka.common.protocol.Errors;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

import io.github.tm.claimcheck.spi.ObjectStoreException;

/**
 * The meters of the filter. The proxy adds its Prometheus registry to Micrometer's global registry,
 * so meters registered there appear on its {@code /metrics} endpoint.
 *
 * <p>Every tag takes one of a fixed set of values. No tag holds a topic name, because a producer
 * chooses it and a mapping pattern can match names that do not exist, so clients could create
 * series without limit. All series are registered up front, so each one reads zero before the first
 * event instead of being absent. The timers, which every store call records, are also kept, so that
 * a call neither builds a meter nor looks one up.
 */
final class ClaimCheckMetrics {

    static final String PRODUCE_REQUESTS_FAILED = "claim_check_produce_requests_failed";
    static final String FETCH_PARTITIONS_FAILED = "claim_check_fetch_partitions_failed";
    static final String FETCH_PARTITIONS_CUT = "claim_check_fetch_partitions_cut";
    static final String FETCH_DOWNLOADS_TIMED_OUT = "claim_check_fetch_downloads_timed_out";
    static final String STORE_CALL_DURATION = "claim_check_store_call_duration";

    private static final List<Errors> PRODUCE_ERRORS =
            List.of(Errors.REQUEST_TIMED_OUT, Errors.MESSAGE_TOO_LARGE);
    private static final List<Errors> FETCH_ERRORS =
            List.of(Errors.UNKNOWN_SERVER_ERROR, Errors.CORRUPT_MESSAGE);
    private static final Duration[] STORE_CALL_BUCKETS = Stream.of(25, 50, 100, 250, 500, 1_000, 2_500, 5_000,
                    10_000, 15_000)
            .map(Duration::ofMillis)
            .toArray(Duration[]::new);

    private final MeterRegistry registry;
    private final Map<StoreOperation, Map<StoreOutcome, Timer>> storeCallDurations =
            new EnumMap<>(StoreOperation.class);

    ClaimCheckMetrics(MeterRegistry registry) {
        this.registry = Objects.requireNonNull(registry, "registry");
        PRODUCE_ERRORS.forEach(this::produceRequestsFailedWith);
        FETCH_ERRORS.forEach(this::fetchPartitionsFailedWith);
        Stream.of(CutCause.values()).forEach(this::fetchPartitionsCutBy);
        fetchDownloadsTimedOut();
        Stream.of(StoreOperation.values())
                .forEach(operation -> storeCallDurations.put(operation, registerStoreCallDurations(operation)));
    }

    /** Counts the request once under each distinct error its partitions failed with. */
    void produceRequestFailed(Collection<Errors> partitionErrors) {
        partitionErrors.stream()
                .distinct()
                .forEach(error -> produceRequestsFailedWith(error).increment());
    }

    void fetchPartitionFailed(Errors error) {
        fetchPartitionsFailedWith(error).increment();
    }

    void fetchPartitionCut(CutCause cause) {
        fetchPartitionsCutBy(cause).increment();
    }

    void fetchDownloadsTimedOut(long downloads) {
        fetchDownloadsTimedOut().increment(downloads);
    }

    Timer.Sample startStoreCall() {
        return Timer.start(registry);
    }

    void storeCallEnded(Timer.Sample call, StoreOperation operation, StoreOutcome outcome) {
        call.stop(storeCallDurations.get(operation).get(outcome));
    }

    private Counter produceRequestsFailedWith(Errors error) {
        return Counter.builder(PRODUCE_REQUESTS_FAILED)
                .description("Produce requests the claim-check filter failed, by partition error code")
                .tag("error", error.name())
                .register(registry);
    }

    private Counter fetchPartitionsFailedWith(Errors error) {
        return Counter.builder(FETCH_PARTITIONS_FAILED)
                .description("Fetch response partitions the claim-check filter failed, by error code")
                .tag("error", error.name())
                .register(registry);
    }

    private Counter fetchPartitionsCutBy(CutCause cause) {
        return Counter.builder(FETCH_PARTITIONS_CUT)
                .description("Fetch response partitions shortened to be fetched again, by cause")
                .tag("cause", tagValue(cause))
                .register(registry);
    }

    private Counter fetchDownloadsTimedOut() {
        return Counter.builder(FETCH_DOWNLOADS_TIMED_OUT)
                .description("Downloads of a fetch response that did not finish within its time limit")
                .register(registry);
    }

    private Map<StoreOutcome, Timer> registerStoreCallDurations(StoreOperation operation) {
        var byOutcome = new EnumMap<StoreOutcome, Timer>(StoreOutcome.class);
        Stream.of(StoreOutcome.values())
                .forEach(outcome -> byOutcome.put(outcome, registerStoreCallDuration(operation, outcome)));
        return byOutcome;
    }

    private Timer registerStoreCallDuration(StoreOperation operation, StoreOutcome outcome) {
        return Timer.builder(STORE_CALL_DURATION)
                .description("Duration of object store calls, by operation and outcome")
                .tag("operation", tagValue(operation))
                .tag("outcome", tagValue(outcome))
                .serviceLevelObjectives(STORE_CALL_BUCKETS)
                .register(registry);
    }

    private static String tagValue(Enum<?> value) {
        return value.name().toLowerCase(Locale.ROOT);
    }

    enum CutCause {
        FETCH_LIMIT,
        TIME_LIMIT
    }

    enum StoreOperation {
        PUT,
        GET
    }

    enum StoreOutcome {
        SUCCESS,
        NOT_FOUND,
        ACCESS_DENIED,
        THROTTLED_OR_UNAVAILABLE,
        TIMEOUT,
        OTHER;

        static StoreOutcome of(ObjectStoreException.Reason reason) {
            return switch (reason) {
                case NOT_FOUND -> NOT_FOUND;
                case ACCESS_DENIED -> ACCESS_DENIED;
                case THROTTLED_OR_UNAVAILABLE -> THROTTLED_OR_UNAVAILABLE;
                case TIMEOUT -> TIMEOUT;
                case OTHER -> OTHER;
            };
        }
    }
}
