/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.mapping;

import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import io.github.tm.claimcheck.spi.MappingChangeListener;
import io.github.tm.claimcheck.spi.MappingSource;
import io.github.tm.claimcheck.spi.MappingSourceException;
import io.github.tm.claimcheck.spi.RawStorageMapping;

import static io.github.tm.claimcheck.mapping.MappingFixtures.ORDERS_NAMESPACE;
import static io.github.tm.claimcheck.mapping.MappingFixtures.ORDERS_STORAGE_ID;
import static io.github.tm.claimcheck.mapping.MappingFixtures.ordersOwnership;
import static io.github.tm.claimcheck.mapping.MappingFixtures.rawMapping;
import static io.github.tm.claimcheck.mapping.MappingFixtures.rawOrdersMapping;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StorageResolverTest {

    @Test
    void loadsInitialSnapshotAndReadsOnlySnapshotOnResolve() {
        var fakeSource = new FakeMappingSource(List.of(rawOrdersMapping()));

        try (var resolver = new StorageResolver(fakeSource, List.of(ordersOwnership()))) {
            assertEquals(1, fakeSource.loadCalls.get());

            var produce = assertInstanceOf(ProduceResolution.Found.class, resolver.resolveForProduce("orders.large"));
            assertEquals(ORDERS_STORAGE_ID, produce.mapping().name());

            var fetch = assertInstanceOf(FetchResolution.Found.class,
                    resolver.resolveForFetch("orders.large", ORDERS_STORAGE_ID));
            assertEquals(ORDERS_STORAGE_ID, fetch.mapping().name());

            // Resolving does no I/O and never re-invokes load().
            assertEquals(1, fakeSource.loadCalls.get());
        }

        assertTrue(fakeSource.closed.get());
    }

    @Test
    void failsFastAndClosesSourceWhenInitialLoadThrows() {
        var failingSource = new FakeMappingSource(List.of()) {
            @Override
            public List<RawStorageMapping> load() {
                loadCalls.incrementAndGet();
                throw new MappingSourceException("cannot read initial mappings");
            }
        };

        assertThrows(MappingSourceException.class,
                () -> new StorageResolver(failingSource, List.of(ordersOwnership())));
        assertEquals(0, failingSource.watchCalls.get());
        assertTrue(failingSource.closed.get());
    }

    @Test
    void closesSourceWhenInitialLoadReturnsNullOrOwnershipRulesAreInvalid() {
        var nullLoadSource = new FakeMappingSource(null);
        assertThrows(NullPointerException.class,
                () -> new StorageResolver(nullLoadSource, List.of(ordersOwnership())));
        assertEquals(0, nullLoadSource.watchCalls.get());
        assertTrue(nullLoadSource.closed.get());

        var validSource = new FakeMappingSource(List.of(rawOrdersMapping()));
        assertThrows(NullPointerException.class,
                () -> new StorageResolver(validSource, null));
        assertTrue(validSource.closed.get());
    }

    @Test
    void closesSourceIfWatchSetupFails() {
        var failingWatch = new FakeMappingSource(List.of(rawOrdersMapping())) {
            @Override
            public void watch(MappingChangeListener listener) {
                throw new MappingSourceException("watch failed");
            }
        };

        assertThrows(MappingSourceException.class,
                () -> new StorageResolver(failingWatch, List.of(ordersOwnership())));
        assertTrue(failingWatch.closed.get());
    }

    @Test
    void swapsSnapshotAtomicallyOnSuccessfulReload() {
        var fakeSource = new FakeMappingSource(List.of(rawOrdersMapping()));

        try (var resolver = new StorageResolver(fakeSource, List.of(ordersOwnership()))) {
            assertInstanceOf(ProduceResolution.Found.class, resolver.resolveForProduce("orders.large"));
            assertInstanceOf(ProduceResolution.Unmapped.class, resolver.resolveForProduce("orders.v2"));

            var oldReadOnly = rawMapping(ORDERS_NAMESPACE, ORDERS_STORAGE_ID, List.of("orders.large"), "readOnly");
            var newActive = rawMapping(ORDERS_NAMESPACE, "orders-v2-store", List.of("orders.v2"), "active");
            fakeSource.emitMappings(List.of(oldReadOnly, newActive));

            assertInstanceOf(ProduceResolution.Unmapped.class, resolver.resolveForProduce("orders.large"));
            var fetchOld = assertInstanceOf(FetchResolution.Found.class,
                    resolver.resolveForFetch("orders.large", ORDERS_STORAGE_ID));
            assertEquals(MappingState.READ_ONLY, fetchOld.mapping().state());

            var produceNew = assertInstanceOf(ProduceResolution.Found.class, resolver.resolveForProduce("orders.v2"));
            assertEquals("orders-v2-store", produceNew.mapping().name());
        }
    }

    @Test
    void retainsLastGoodSnapshotWhenReloadFails() {
        var fakeSource = new FakeMappingSource(List.of(rawOrdersMapping()));

        try (var resolver = new StorageResolver(fakeSource, List.of(ordersOwnership()))) {
            MappingSnapshot before = resolver.currentSnapshot();

            fakeSource.emitFailure(new MappingSourceException("corrupted YAML on reload"));

            assertSame(before, resolver.currentSnapshot());
            var produce = assertInstanceOf(ProduceResolution.Found.class, resolver.resolveForProduce("orders.large"));
            assertEquals(ORDERS_STORAGE_ID, produce.mapping().name());

            fakeSource.emitMappings(null);
            assertSame(before, resolver.currentSnapshot());
        }
    }

    private static class FakeMappingSource implements MappingSource {
        final AtomicInteger loadCalls = new AtomicInteger();
        final AtomicInteger watchCalls = new AtomicInteger();
        final AtomicBoolean closed = new AtomicBoolean();
        private final List<RawStorageMapping> initial;
        private volatile MappingChangeListener listener;

        FakeMappingSource(List<RawStorageMapping> initial) {
            this.initial = initial;
        }

        @Override
        public List<RawStorageMapping> load() {
            loadCalls.incrementAndGet();
            return initial;
        }

        @Override
        public void watch(MappingChangeListener listener) {
            watchCalls.incrementAndGet();
            this.listener = listener;
        }

        @Override
        public void close() {
            closed.set(true);
        }

        void emitMappings(List<RawStorageMapping> mappings) {
            listener.onMappings(mappings);
        }

        void emitFailure(Throwable error) {
            listener.onFailure(error);
        }
    }
}
