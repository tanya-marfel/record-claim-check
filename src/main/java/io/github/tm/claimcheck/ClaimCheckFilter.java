/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck;

import java.util.Objects;
import java.util.concurrent.CompletionStage;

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

import io.github.tm.claimcheck.envelope.EnvelopeCodec;
import io.github.tm.claimcheck.mapping.StorageResolver;
import io.github.tm.claimcheck.spi.ObjectStore;

/**
 * Non-blocking Kroxylicious claim-check filter implementing {@link ProduceRequestFilter}
 * and {@link FetchResponseFilter} (ADRs 0001-0010).
 */
public final class ClaimCheckFilter implements ProduceRequestFilter, FetchResponseFilter {

    private final ProduceOffloader produceOffloader;
    private final FetchRestorer fetchRestorer;

    public ClaimCheckFilter(
            StorageResolver resolver,
            ObjectStore objectStore,
            EnvelopeCodec envelopeCodec,
            long defaultThresholdBytes,
            long maxValueBytes,
            FilterDispatchExecutor dispatchExecutor
    ) {
        Objects.requireNonNull(resolver, "resolver");
        Objects.requireNonNull(objectStore, "objectStore");
        Objects.requireNonNull(envelopeCodec, "envelopeCodec");
        if (defaultThresholdBytes <= 0) {
            throw new IllegalArgumentException("defaultThresholdBytes must be positive");
        }
        if (maxValueBytes < defaultThresholdBytes || maxValueBytes > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(
                    "maxValueBytes must be between defaultThresholdBytes and Integer.MAX_VALUE");
        }
        this.produceOffloader = new ProduceOffloader(
                resolver, objectStore, envelopeCodec, defaultThresholdBytes, maxValueBytes, dispatchExecutor);
        this.fetchRestorer = new FetchRestorer(
                resolver, objectStore, envelopeCodec, maxValueBytes, dispatchExecutor);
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
