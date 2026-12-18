/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.time.Duration;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Builds and stops the small pools this plugin keeps away from the proxy's event loops.
 */
final class BoundedExecutors {

    private static final Logger LOGGER = LoggerFactory.getLogger(BoundedExecutors.class);

    private static final long NO_KEEP_ALIVE = 0L;

    private BoundedExecutors() {
    }

    /**
     * Builds a fixed pool whose queue is bounded, so work that cannot keep up is rejected at
     * submission rather than accumulating on the heap. Rejection is handled by the caller: a
     * credential resolution becomes a retriable failure, and a resource close falls back to the
     * calling thread.
     */
    static ExecutorService fixedPool(int threads, int queueCapacity, String threadNamePrefix) {
        return new ThreadPoolExecutor(
                threads,
                threads,
                NO_KEEP_ALIVE,
                TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(queueCapacity),
                daemonThreads(threadNamePrefix),
                new ThreadPoolExecutor.AbortPolicy());
    }

    /**
     * Waits up to {@code timeout} for {@code executor} to finish, logging when it does not.
     */
    static void awaitTermination(ExecutorService executor, String name, Duration timeout) {
        try {
            if (!executor.awaitTermination(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
                LOGGER.warn("{} executor did not terminate within {}", name, timeout);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static ThreadFactory daemonThreads(String prefix) {
        var counter = new AtomicInteger();
        return runnable -> {
            var thread = new Thread(runnable, prefix + counter.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
    }
}
