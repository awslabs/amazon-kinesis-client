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
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import lombok.Getter;
import lombok.RequiredArgsConstructor;
import software.amazon.kinesis.annotations.KinesisClientInternalApi;
import software.amazon.kinesis.leases.Lease;
import software.amazon.kinesis.retrieval.kpl.ExtendedSequenceNumber;

/**
 * The leases of one LeaseAssignmentManager run that no worker is actively processing: SHARD_END leases (owned or
 * not), which are never assigned, and expired or unassigned leases, which are assigned in this run. Call
 * {@link #classify()} first, then {@link #sort()} before assigning the expired or unassigned leases.
 */
@KinesisClientInternalApi
@RequiredArgsConstructor
public final class InactiveLeasesHelper {
    private final LeaseTableScanView view;

    private final List<Lease> shardEndLeases = new ArrayList<>();

    /** Mutable: the deciders remove the leases they assign. */
    @Getter
    private final List<Lease> expiredOrUnassignedLeases = new ArrayList<>();

    /** Unmodifiable: the eviction and the deletion queueing only read it. */
    public List<Lease> getShardEndLeases() {
        return Collections.unmodifiableList(shardEndLeases);
    }

    /**
     * Collects the SHARD_END leases and the (non-SHARD_END) expired or unassigned leases, and marks the latter for
     * direct reassignment.
     *
     * <p>The leases to assign don't include leases of a worker whose WorkerMetricStats expired but whose lease
     * hasn't (based on the leaseCounter). If a worker has died, its leases expire and are assigned in a later run.
     *
     * @return this, to chain a getter or {@link #sort()}
     */
    public InactiveLeasesHelper classify() {
        for (final Lease lease : view.getLeaseList()) {
            if (isShardEnd(lease)) {
                shardEndLeases.add(lease);
            } else if (isExpiredOrUnassigned(lease)) {
                lease.isExpiredOrUnassigned(true);
                expiredOrUnassignedLeases.add(lease);
            }
        }
        return this;
    }

    /**
     * Sorts the expired or unassigned leases, in place, into assignment order: ready leases (every parent lease at
     * SHARD_END or gone) before leases still waiting on a parent, so a waiting lease only gets a slot no ready
     * lease needs; then lastCounterIncrementNanos, the order the deciders used to sort into themselves (unassigned
     * leases first, then the least recently renewed).
     *
     * @return this, to chain {@link #getExpiredOrUnassignedLeases()}
     */
    public InactiveLeasesHelper sort() {
        // A local, so the lookup's map is garbage as soon as this returns.
        final LeaseLookupHelper leaseLookup = new LeaseLookupHelper(view.getLeaseList());

        // false sorts before true, so ready leases come first
        expiredOrUnassignedLeases.sort(Comparator.comparing((Lease lease) -> !isReady(lease, leaseLookup))
                .thenComparingLong(Lease::lastCounterIncrementNanos));
        return this;
    }

    /** Whether each of the lease's parent leases is at SHARD_END or gone, so its shard can start once it's owned. */
    private static boolean isReady(final Lease lease, final LeaseLookupHelper leaseLookup) {
        for (final Lease parent : leaseLookup.getParents(lease)) {
            if (!isShardEnd(parent)) {
                return false;
            }
        }
        return true;
    }

    private boolean isExpiredOrUnassigned(final Lease lease) {
        return lease.isExpired(
                        TimeUnit.MILLISECONDS.toNanos(view.getLeaseDurationMillis()), view.getLeaseTableScanTime())
                || Objects.isNull(lease.actualOwner());
    }

    private static boolean isShardEnd(final Lease lease) {
        return ExtendedSequenceNumber.SHARD_END.equals(lease.checkpoint());
    }
}
