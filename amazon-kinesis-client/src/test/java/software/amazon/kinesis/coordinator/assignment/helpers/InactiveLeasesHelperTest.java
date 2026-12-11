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
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import software.amazon.kinesis.leases.Lease;
import software.amazon.kinesis.retrieval.kpl.ExtendedSequenceNumber;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class InactiveLeasesHelperTest {
    private static final long LEASE_DURATION_MILLIS = 10_000L;
    private static final long SCAN_TIME_NANOS = TimeUnit.SECONDS.toNanos(1_000);
    /** Renewed 1 second before the scan, well within the lease duration. */
    private static final long RENEWED_NANOS = SCAN_TIME_NANOS - TimeUnit.SECONDS.toNanos(1);
    /** Last renewed 20 seconds before the scan, longer ago than the lease duration. */
    private static final long EXPIRED_NANOS = SCAN_TIME_NANOS - TimeUnit.SECONDS.toNanos(20);

    private static final ExtendedSequenceNumber PROCESSING = new ExtendedSequenceNumber("12345");
    private static final ExtendedSequenceNumber SHARD_END = ExtendedSequenceNumber.SHARD_END;
    private static final ExtendedSequenceNumber TRIM_HORIZON = ExtendedSequenceNumber.TRIM_HORIZON;

    /** SHARD_END leases are collected whether or not a worker still owns them. */
    @Test
    void classify_shardEndLeases_collectedWhetherOwnedOrNot() {
        final Lease owned = lease("owned", "worker", SHARD_END, RENEWED_NANOS);
        final Lease unowned = lease("unowned", null, SHARD_END, RENEWED_NANOS);

        final InactiveLeasesHelper helper = new InactiveLeasesHelper(view(owned, unowned)).classify();

        assertEquals(Arrays.asList(owned, unowned), helper.getShardEndLeases());
        assertTrue(helper.getExpiredOrUnassignedLeases().isEmpty());
    }

    /**
     * An unowned SHARD_END lease goes only in the SHARD_END list, and isn't marked expired or unassigned: it's never
     * assigned, even though it has no owner.
     */
    @Test
    void classify_unownedShardEndLease_notAssigned() {
        final Lease lease = lease("lease", null, SHARD_END, EXPIRED_NANOS);

        final InactiveLeasesHelper helper = new InactiveLeasesHelper(view(lease)).classify();

        assertEquals(Collections.singletonList(lease), helper.getShardEndLeases());
        assertTrue(helper.getExpiredOrUnassignedLeases().isEmpty());
        assertFalse(lease.isExpiredOrUnassigned());
    }

    /** An unowned lease that isn't at SHARD_END is to be assigned, and is marked expired or unassigned. */
    @Test
    void classify_unownedLease_expiredOrUnassignedAndMarked() {
        final Lease lease = lease("lease", null, TRIM_HORIZON, 0L);

        final InactiveLeasesHelper helper = new InactiveLeasesHelper(view(lease)).classify();

        assertEquals(Collections.singletonList(lease), helper.getExpiredOrUnassignedLeases());
        assertTrue(lease.isExpiredOrUnassigned());
        assertTrue(helper.getShardEndLeases().isEmpty());
    }

    /** An owned lease that hasn't been renewed within the lease duration is to be assigned, and is marked. */
    @Test
    void classify_expiredOwnedLease_expiredOrUnassignedAndMarked() {
        final Lease lease = lease("lease", "worker", PROCESSING, EXPIRED_NANOS);

        final InactiveLeasesHelper helper = new InactiveLeasesHelper(view(lease)).classify();

        assertEquals(Collections.singletonList(lease), helper.getExpiredOrUnassignedLeases());
        assertTrue(lease.isExpiredOrUnassigned());
    }

    /** An owned lease that's being renewed is left with its owner: it's in neither list, and isn't marked. */
    @Test
    void classify_renewingOwnedLease_left() {
        final Lease lease = lease("lease", "worker", PROCESSING, RENEWED_NANOS);

        final InactiveLeasesHelper helper = new InactiveLeasesHelper(view(lease)).classify();

        assertTrue(helper.getShardEndLeases().isEmpty());
        assertTrue(helper.getExpiredOrUnassignedLeases().isEmpty());
        assertFalse(lease.isExpiredOrUnassigned());
    }

    /**
     * A ready lease is offered before a lease still waiting on its parent, even when the waiting lease would come
     * first by lastCounterIncrementNanos.
     */
    @Test
    void sort_readyLeasesBeforeWaitingLeases() {
        final Lease parent = lease("parent", "worker", PROCESSING, RENEWED_NANOS);
        final Lease waiting = lease("waiting", null, TRIM_HORIZON, 0L, "parent");
        final Lease ready = lease("ready", null, TRIM_HORIZON, 5L);

        final List<Lease> sorted = new InactiveLeasesHelper(view(parent, waiting, ready))
                .classify()
                .sort()
                .getExpiredOrUnassignedLeases();

        assertEquals(Arrays.asList(ready, waiting), sorted);
    }

    /**
     * A lease is ready when its parent lease is at SHARD_END, and also when its parent lease is gone from the lease
     * table (it was already deleted).
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void sort_parentAtShardEndOrGone_isReady(final boolean parentGone) {
        final List<Lease> leases = new ArrayList<>();
        if (!parentGone) {
            leases.add(lease("finishedParent", "worker", SHARD_END, RENEWED_NANOS));
        }
        final Lease ready = lease("ready", null, TRIM_HORIZON, 10L, "finishedParent");
        leases.add(ready);
        // A waiting lease that would come first by lastCounterIncrementNanos, so only readiness explains the order.
        leases.add(lease("unfinishedParent", "worker", PROCESSING, RENEWED_NANOS));
        final Lease waiting = lease("waiting", null, TRIM_HORIZON, 0L, "unfinishedParent");
        leases.add(waiting);

        final List<Lease> sorted =
                new InactiveLeasesHelper(view(leases)).classify().sort().getExpiredOrUnassignedLeases();

        assertEquals(Arrays.asList(ready, waiting), sorted);
    }

    /** A merge child is waiting until every parent lease is at SHARD_END or gone, not just one of them. */
    @Test
    void sort_mergeChildWithOneUnfinishedParent_isWaiting() {
        final Lease finishedParent = lease("parent0", "worker", SHARD_END, RENEWED_NANOS);
        final Lease unfinishedParent = lease("parent1", "worker", PROCESSING, RENEWED_NANOS);
        final Lease mergeChild = lease("mergeChild", null, TRIM_HORIZON, 0L, "parent0", "parent1");
        final Lease ready = lease("ready", null, TRIM_HORIZON, 10L);

        final List<Lease> sorted = new InactiveLeasesHelper(view(finishedParent, unfinishedParent, mergeChild, ready))
                .classify()
                .sort()
                .getExpiredOrUnassignedLeases();

        assertEquals(Arrays.asList(ready, mergeChild), sorted);
    }

    /**
     * Leases that are equally ready are in lastCounterIncrementNanos order, as the deciders sorted them before:
     * unassigned leases (0) first, then the least recently renewed.
     */
    @Test
    void sort_sameReadiness_byLastCounterIncrementNanos() {
        final Lease renewedLast = lease("renewedLast", "worker", PROCESSING, EXPIRED_NANOS + 2);
        final Lease unassigned = lease("unassigned", null, TRIM_HORIZON, 0L);
        final Lease renewedFirst = lease("renewedFirst", "worker", PROCESSING, EXPIRED_NANOS + 1);

        final List<Lease> sorted = new InactiveLeasesHelper(view(renewedLast, unassigned, renewedFirst))
                .classify()
                .sort()
                .getExpiredOrUnassignedLeases();

        assertEquals(Arrays.asList(unassigned, renewedFirst, renewedLast), sorted);
    }

    /** The SHARD_END list can't be changed by callers: the eviction and the deletion queueing only read it. */
    @Test
    void getShardEndLeases_isUnmodifiable() {
        final InactiveLeasesHelper helper =
                new InactiveLeasesHelper(view(lease("lease", null, SHARD_END, RENEWED_NANOS))).classify();

        assertThrows(UnsupportedOperationException.class, () -> helper.getShardEndLeases()
                .add(lease("other", null, SHARD_END, RENEWED_NANOS)));
    }

    /** classify() and sort() return the helper itself, so the calls and a getter can be chained. */
    @Test
    void classifyThenSort_chain_returnsSameHelper() {
        final InactiveLeasesHelper helper = new InactiveLeasesHelper(view());

        assertSame(helper, helper.classify());
        assertSame(helper, helper.sort());
    }

    private static Lease lease(
            final String leaseKey,
            final String owner,
            final ExtendedSequenceNumber checkpoint,
            final long lastCounterIncrementNanos,
            final String... parentShardIds) {
        final Lease lease = new Lease();
        lease.leaseKey(leaseKey);
        lease.leaseOwner(owner);
        lease.checkpoint(checkpoint);
        lease.lastCounterIncrementNanos(lastCounterIncrementNanos);
        lease.parentShardIds(Arrays.asList(parentShardIds));
        return lease;
    }

    private static LeaseTableScanView view(final Lease... leases) {
        return view(Arrays.asList(leases));
    }

    /** A scan of the given leases, at {@link #SCAN_TIME_NANOS}, with a {@link #LEASE_DURATION_MILLIS} lease. */
    private static LeaseTableScanView view(final List<Lease> leases) {
        return new LeaseTableScanView() {
            @Override
            public List<Lease> getLeaseList() {
                return leases;
            }

            @Override
            public long getLeaseTableScanTime() {
                return SCAN_TIME_NANOS;
            }

            @Override
            public long getLeaseDurationMillis() {
                return LEASE_DURATION_MILLIS;
            }
        };
    }
}
