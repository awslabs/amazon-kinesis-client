/*
 * Copyright 2026 Amazon.com, Inc. or its affiliates.
 * Licensed under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package software.amazon.kinesis.coordinator.assignment.helpers;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import software.amazon.awssdk.services.cloudwatch.model.StandardUnit;
import software.amazon.kinesis.leases.Lease;
import software.amazon.kinesis.leases.LeaseRefresher;
import software.amazon.kinesis.leases.exceptions.DependencyException;
import software.amazon.kinesis.metrics.MetricsLevel;
import software.amazon.kinesis.metrics.MetricsScope;
import software.amazon.kinesis.retrieval.kpl.ExtendedSequenceNumber;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class ShardEndLeaseEvictionHelperTest {
    private static final String WORKER = "worker";

    private LeaseRefresher leaseRefresher;
    private FakeLeaseOwnershipView view;
    private MetricsScope metricsScope;

    @BeforeEach
    void setUp() {
        leaseRefresher = mock(LeaseRefresher.class);
        view = new FakeLeaseOwnershipView();
        metricsScope = mock(MetricsScope.class);
    }

    /** A successful eviction frees the lease's slot: the lease is no longer counted under its worker, or anywhere. */
    @Test
    void evict_success_slotFreed() throws Exception {
        final Lease lease = ownedShardEndLease("lease");
        evictionSucceeds(lease);

        evict(lease);

        assertFalse(view.counts(WORKER, lease));
        assertFalse(view.countedAnywhere(lease));
    }

    /**
     * A successful eviction changes the lease's leaseCounter and leaseOwner, which changes its hashCode. The lease is
     * removed from its worker's set before the eviction, so the set has no stale entry afterwards: removing it after
     * the eviction would silently fail, and the worker would stay counted as holding it.
     */
    @Test
    void evict_successChangesHashCode_noStaleEntry() throws Exception {
        final Lease lease = ownedShardEndLease("lease");
        final int hashCodeBeforeEviction = lease.hashCode();
        evictionSucceeds(lease);

        evict(lease);

        assertNotEquals(hashCodeBeforeEviction, lease.hashCode());
        assertTrue(view.leasesOf(WORKER).isEmpty());
    }

    /**
     * An eviction whose condition fails (the lease's owner changed since the scan) leaves the lease counted under the
     * same worker, so nothing is assigned into a slot that wasn't freed. Relies on
     * {@link ShardEndLeaseEvictionHelper#MAX_FAILED_LEASE_EVICTIONS_PER_RUN} being more than 1, so one failure doesn't
     * throw.
     */
    @Test
    void evict_conditionFails_slotStaysCounted() throws Exception {
        final Lease lease = ownedShardEndLease("lease");
        when(leaseRefresher.evictLease(same(lease))).thenReturn(false);

        evict(lease);

        assertTrue(view.counts(WORKER, lease));
    }

    /**
     * An eviction call that throws leaves the lease counted under the same worker, and counts as a failure. Relies on
     * {@link ShardEndLeaseEvictionHelper#MAX_FAILED_LEASE_EVICTIONS_PER_RUN} being more than 1, so one failure doesn't
     * throw.
     */
    @Test
    void evict_throws_slotStaysCountedAndCountedAsFailure() throws Exception {
        final Lease lease = ownedShardEndLease("lease");
        when(leaseRefresher.evictLease(same(lease))).thenThrow(new DependencyException(new RuntimeException()));

        evict(lease);

        assertTrue(view.counts(WORKER, lease));
        verifyCount("FailedShardEndLeaseEvictions", 1);
    }

    /**
     * Every lease is removed from its worker's set before any eviction call starts, even with the evictions running in
     * parallel: an eviction can change a lease's hashCode as soon as it starts.
     */
    @Test
    void evict_removesBeforeAnyEviction() throws Exception {
        final LeaseOwnershipView mockView = mock(LeaseOwnershipView.class);
        final List<Lease> leases =
                Arrays.asList(ownedShardEndLease("lease0"), ownedShardEndLease("lease1"), ownedShardEndLease("lease2"));
        when(leaseRefresher.evictLease(any())).thenReturn(true);
        final ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            new ShardEndLeaseEvictionHelper(leaseRefresher, executor, mockView)
                    .parallelyEvictOwnedShardEndLeases(leases, metricsScope);
        } finally {
            executor.shutdownNow();
        }

        // The removes happen one at a time on the calling thread, in list order. The evictions run in parallel, so
        // they're checked as a group: three evictLease calls after the last remove, in any order among themselves.
        final InOrder inOrder = inOrder(mockView, leaseRefresher);
        inOrder.verify(mockView).removeLeaseFromOwner(leases.get(0));
        inOrder.verify(mockView).removeLeaseFromOwner(leases.get(1));
        inOrder.verify(mockView).removeLeaseFromOwner(leases.get(2));
        inOrder.verify(leaseRefresher, times(3)).evictLease(any());
    }

    /**
     * The evicted and failed counts, and the latency of the evictions, are emitted. Relies on
     * {@link ShardEndLeaseEvictionHelper#MAX_FAILED_LEASE_EVICTIONS_PER_RUN} being more than 2, so its two failures
     * don't throw.
     */
    @Test
    void evict_metrics_reportEvictedAndFailed() throws Exception {
        final Lease evicted0 = ownedShardEndLease("evicted0");
        final Lease evicted1 = ownedShardEndLease("evicted1");
        final Lease conditionFailed = ownedShardEndLease("conditionFailed");
        final Lease threw = ownedShardEndLease("threw");
        evictionSucceeds(evicted0);
        evictionSucceeds(evicted1);
        when(leaseRefresher.evictLease(same(conditionFailed))).thenReturn(false);
        when(leaseRefresher.evictLease(same(threw))).thenThrow(new DependencyException(new RuntimeException()));

        evict(evicted0, evicted1, conditionFailed, threw);

        verifyCount("ShardEndLeaseEvictions", 2);
        verifyCount("FailedShardEndLeaseEvictions", 2);
        verify(metricsScope)
                .addData(
                        eq("EvictShardEndLeases.Time"),
                        anyDouble(),
                        eq(StandardUnit.MILLISECONDS),
                        eq(MetricsLevel.DETAILED));
    }

    /**
     * At the failure limit, the run is failed with an exception, but only after the leases that weren't evicted are
     * counted under their worker again.
     */
    @Test
    void evict_failuresAtLimit_throwsAfterRestoringView() throws Exception {
        final List<Lease> leases = failingLeases(ShardEndLeaseEvictionHelper.MAX_FAILED_LEASE_EVICTIONS_PER_RUN);

        assertThrows(DependencyException.class, () -> evict(leases));

        assertTrue(leases.stream().allMatch(lease -> view.counts(WORKER, lease)));
    }

    /** One failure below the limit doesn't fail the run. */
    @Test
    void evict_failuresBelowLimit_doesNotThrow() throws Exception {
        final List<Lease> leases = failingLeases(ShardEndLeaseEvictionHelper.MAX_FAILED_LEASE_EVICTIONS_PER_RUN - 1);

        assertDoesNotThrow(() -> evict(leases));
    }

    /** With no leases, no eviction is attempted, and both counts are 0. */
    @Test
    void evict_noLeases_noCallsZeroCounts() throws Exception {
        evict();

        verifyNoInteractions(leaseRefresher);
        verifyCount("ShardEndLeaseEvictions", 0);
        verifyCount("FailedShardEndLeaseEvictions", 0);
    }

    /** The eviction calls run on the executor the helper was given, one task per lease. */
    @Test
    void evict_usesGivenExecutor() throws Exception {
        final List<Lease> leases = Arrays.asList(ownedShardEndLease("lease0"), ownedShardEndLease("lease1"));
        for (final Lease lease : leases) {
            evictionSucceeds(lease);
        }
        // A mock executor that runs each task on the calling thread; without running them, the evictions would never
        // complete.
        final Executor executor = mock(Executor.class);
        doAnswer(invocation -> {
                    // invocation is the recorded call executor.execute(task), and getArgument(0) is that call's first
                    // (and only) argument: the task itself. execute is declared execute(Runnable command), so it's
                    // always a Runnable.
                    final Runnable task = invocation.getArgument(0);
                    task.run();
                    return null;
                })
                .when(executor)
                .execute(any());

        new ShardEndLeaseEvictionHelper(leaseRefresher, executor, view)
                .parallelyEvictOwnedShardEndLeases(leases, metricsScope);

        verify(executor, times(leases.size())).execute(any());
    }

    /** Evicts the leases on the calling thread, so the tests that don't test parallelism are deterministic. */
    private void evict(final Lease... leases) throws DependencyException {
        evict(Arrays.asList(leases));
    }

    private void evict(final List<Lease> leases) throws DependencyException {
        new ShardEndLeaseEvictionHelper(leaseRefresher, Runnable::run, view)
                .parallelyEvictOwnedShardEndLeases(leases, metricsScope);
    }

    /** A SHARD_END lease owned by {@link #WORKER}, counted under it in the view. */
    private Lease ownedShardEndLease(final String leaseKey) {
        final Lease lease = new Lease();
        lease.leaseKey(leaseKey);
        lease.leaseOwner(WORKER);
        lease.leaseCounter(1L);
        lease.checkpoint(ExtendedSequenceNumber.SHARD_END);
        view.count(lease);
        return lease;
    }

    private List<Lease> failingLeases(final int count) throws Exception {
        final List<Lease> leases = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            final Lease lease = ownedShardEndLease("lease" + i);
            when(leaseRefresher.evictLease(same(lease))).thenReturn(false);
            leases.add(lease);
        }
        return leases;
    }

    /**
     * Stubs a successful eviction that changes the lease the way DynamoDBLeaseRefresher.evictLease does: it copies the
     * new leaseOwner (removed) and leaseCounter (incremented) onto the lease.
     */
    private void evictionSucceeds(final Lease lease) throws Exception {
        when(leaseRefresher.evictLease(same(lease))).thenAnswer(invocation -> {
            lease.leaseOwner(null);
            lease.leaseCounter(lease.leaseCounter() + 1);
            return true;
        });
    }

    private void verifyCount(final String metricName, final long count) {
        verify(metricsScope).addData(metricName, count, StandardUnit.COUNT, MetricsLevel.SUMMARY);
    }

    /**
     * Counts leases per worker the way the LeaseAssignmentManager's in-memory view does: in a HashSet per worker, keyed
     * by the lease's actualOwner when it's removed. Like the real view, removing a lease whose hashCode changed after
     * it was added would silently leave a stale entry; the helper avoids that by removing every lease before evicting
     * it, and keeping that behavior here lets the tests catch a change that breaks the ordering.
     */
    private static final class FakeLeaseOwnershipView implements LeaseOwnershipView {
        private final Map<String, Set<Lease>> leasesByOwner = new HashMap<>();

        /** Counts the lease under its current owner, as loading the view does. */
        void count(final Lease lease) {
            leasesByOwner
                    .computeIfAbsent(lease.actualOwner(), owner -> new HashSet<>())
                    .add(lease);
        }

        @Override
        public void removeLeaseFromOwner(final Lease lease) {
            leasesByOwner.getOrDefault(lease.actualOwner(), new HashSet<>()).remove(lease);
        }

        @Override
        public void addLeaseToOwner(final Lease lease, final String owner) {
            leasesByOwner.computeIfAbsent(owner, key -> new HashSet<>()).add(lease);
        }

        Set<Lease> leasesOf(final String owner) {
            return leasesByOwner.getOrDefault(owner, Collections.emptySet());
        }

        /**
         * Whether the owner's set holds this exact lease object. Compares by identity while iterating, so it also finds
         * a stale entry whose hashCode no longer matches.
         */
        boolean counts(final String owner, final Lease lease) {
            return leasesOf(owner).stream().anyMatch(held -> held == lease);
        }

        boolean countedAnywhere(final Lease lease) {
            return leasesByOwner.values().stream()
                    .anyMatch(leases -> leases.stream().anyMatch(held -> held == lease));
        }
    }
}
