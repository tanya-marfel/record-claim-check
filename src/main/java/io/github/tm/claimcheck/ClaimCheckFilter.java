/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CompletionStage;
import java.util.function.LongSupplier;

import io.kroxylicious.kafka.common.message.FetchResponseData;
import io.kroxylicious.kafka.common.message.ProduceRequestData;
import io.kroxylicious.kafka.common.message.RequestHeaderData;
import io.kroxylicious.kafka.common.message.ResponseHeaderData;
import io.kroxylicious.proxy.filter.FetchResponseFilter;
import io.kroxylicious.proxy.filter.FilterContext;
import io.kroxylicious.proxy.filter.FilterDispatchExecutor;
import io.kroxylicious.proxy.filter.ProduceRequestFilter;
import io.kroxylicious.proxy.filter.RequestFilterResult;
import io.kroxylicious.proxy.filter.ResponseFilterResult;

import io.micrometer.core.instrument.Metrics;

import io.github.tm.claimcheck.envelope.EnvelopeCodec;
import io.github.tm.claimcheck.mapping.StorageResolver;
import io.github.tm.claimcheck.spi.ObjectStore;

/**
 * Non-blocking Kroxylicious claim-check filter implementing {@link ProduceRequestFilter}
 * and {@link FetchResponseFilter} (ADRs 0001-0010).
 */
public final class ClaimCheckFilter implements ProduceRequestFilter, FetchResponseFilter {

    /** Below the 20 s after which Kroxylicious closes the connection. */
    static final Duration STORE_TIME_BUDGET = Duration.ofSeconds(15);

    /** Per produce request and per fetch response. */
    static final int MAX_CONCURRENT_STORE_CALLS = 8;

    private final ProduceOffloader produceOffloader;
    private final FetchRestorer fetchRestorer;

    public ClaimCheckFilter(
            StorageResolver resolver,
            ObjectStore objectStore,
            EnvelopeCodec envelopeCodec,
            long defaultThresholdBytes,
            long maxValueBytes,
            FetchLimits fetchLimits,
            FilterDispatchExecutor dispatchExecutor
    ) {
        this(resolver, objectStore, envelopeCodec, defaultThresholdBytes, maxValueBytes, fetchLimits,
                dispatchExecutor, System::nanoTime, new ClaimCheckMetrics(Metrics.globalRegistry));
    }

    ClaimCheckFilter(
            StorageResolver resolver,
            ObjectStore objectStore,
            EnvelopeCodec envelopeCodec,
            long defaultThresholdBytes,
            long maxValueBytes,
            FetchLimits fetchLimits,
            FilterDispatchExecutor dispatchExecutor,
            LongSupplier nanoTime,
            ClaimCheckMetrics metrics
    ) {
        Objects.requireNonNull(resolver, "resolver");
        Objects.requireNonNull(objectStore, "objectStore");
        Objects.requireNonNull(envelopeCodec, "envelopeCodec");
        ClaimCheckSupport.validateSizeBounds(defaultThresholdBytes, "defaultThresholdBytes", maxValueBytes);
        Objects.requireNonNull(fetchLimits, "fetchLimits");
        Objects.requireNonNull(dispatchExecutor, "dispatchExecutor");
        Objects.requireNonNull(nanoTime, "nanoTime");
        Objects.requireNonNull(metrics, "metrics");
        var meteredStore = new MeteredObjectStore(objectStore, metrics);
        this.produceOffloader = new ProduceOffloader(
                resolver, meteredStore, envelopeCodec, defaultThresholdBytes, maxValueBytes, dispatchExecutor,
                nanoTime, metrics);
        this.fetchRestorer = new FetchRestorer(
                resolver, meteredStore, envelopeCodec, maxValueBytes, fetchLimits, dispatchExecutor, nanoTime,
                metrics);
    }

    @Override
    public CompletionStage<RequestFilterResult> onProduceRequest(
            short apiVersion,
            RequestHeaderData header,
            ProduceRequestData request,
            FilterContext context
    ) {
        return produceOffloader.offload(header, request, context);
    }

    @Override
    public CompletionStage<ResponseFilterResult> onFetchResponse(
            short apiVersion,
            ResponseHeaderData header,
            FetchResponseData response,
            FilterContext context
    ) {
        return fetchRestorer.restore(header, response, context);
    }
}
