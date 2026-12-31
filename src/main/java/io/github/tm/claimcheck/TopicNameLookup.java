/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck;

import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.kroxylicious.kafka.common.Uuid;
import io.kroxylicious.proxy.filter.FilterContext;
import io.kroxylicious.proxy.filter.FilterDispatchExecutor;
import io.kroxylicious.proxy.filter.metadata.TopicNameMapping;

/**
 * Looks up topic names within a {@link Deadline}. Kroxylicious gives its own lookup as long as it
 * gives the filter, so a lookup that stalls would otherwise end in a closed connection. Names that
 * do not arrive in time are left unresolved, and their partitions fail like any other unresolved
 * name (ADR 0012).
 */
final class TopicNameLookup {

    private static final Logger LOGGER = LoggerFactory.getLogger(TopicNameLookup.class);

    private TopicNameLookup() {
    }

    static CompletionStage<TopicNameMapping> within(
            Deadline deadline, Set<Uuid> topicIds, FilterContext context, FilterDispatchExecutor dispatchExecutor) {
        var answer = new CompletableFuture<TopicNameMapping>();
        var timer = dispatchExecutor.schedule(
                () -> giveUp(answer, topicIds.size()), deadline.timeLeft().toMillis(), TimeUnit.MILLISECONDS);
        context.topicNames(topicIds).whenComplete((topicNames, failure) -> {
            timer.cancel(false);
            if (failure == null) {
                answer.complete(topicNames);
            } else {
                answer.completeExceptionally(failure);
            }
        });
        return answer;
    }

    private static void giveUp(CompletableFuture<TopicNameMapping> answer, int topics) {
        LOGGER.warn("Topic name lookup ran out of time topics={}", topics);
        answer.complete(TopicNameMapping.EMPTY);
    }
}
