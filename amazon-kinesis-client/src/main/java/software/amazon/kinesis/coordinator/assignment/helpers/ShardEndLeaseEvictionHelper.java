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

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executor;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import software.amazon.kinesis.annotations.KinesisClientInternalApi;
import software.amazon.kinesis.common.FutureUtils;
import software.amazon.kinesis.leases.Lease;
import software.amazon.kinesis.leases.LeaseRefresher;
import software.amazon.kinesis.leases.exceptions.DependencyException;
import software.amazon.kinesis.metrics.MetricsLevel;
import software.amazon.kinesis.metrics.MetricsScope;
import software.amazon.kinesis.metrics.MetricsUtil;

/**
 * Evicts owned SHARD_END leases for the LeaseAssignmentManager, in parallel, and updates its in-memory view to match.
 * Their shards are done, so they never need their slots again, and the leader doesn't assign them again.
 */
@Slf4j
@KinesisClientInternalApi
@RequiredArgsConstructor
public final class ShardEndLeaseEvictionHelper {
    /** If this many lease evictions fail in one run, the run fails before assigning any lease. */
    public static final int MAX_FAILED_LEASE_EVICTIONS_PER_RUN = 20;

    private final LeaseRefresher leaseRefresher;
    /** Runs the eviction calls. */
    private final Executor executor;

    private final LeaseOwnershipView view;

    /**
     * Evicts the given owned SHARD_END leases, in parallel.
     *
     * <p>A successful eviction moves the lease off its worker in the in-memory view, so the deciders see the freed
     * slot. An eviction that doesn't happen leaves the lease, and its slot, with its owner, so nothing is assigned
     * into a slot that wasn't freed. If {@link #MAX_FAILED_LEASE_EVICTIONS_PER_RUN} or more evictions fail, this
     * throws, so the run fails before any assignment. A failure is an eviction call that threw or whose condition
     * failed. Calls that throw are failed DynamoDB calls (for example, throttling), so the lease table or this
     * leader's access to it is likely unhealthy, and the assignment writes would likely fail the same way. Condition
     * failures (the lease's owner changed since the scan) are rare, and are counted too for simplicity. During an
     * algorithm-migration deployment, the primary version Leader and the DeployingLeader can both evict, so one can
     * lose a race to the other and get a condition failure. Reaching the limit that way takes a reshard during the
     * deployment and many races in one run, and the next run's scan sees those leases already unowned, so it doesn't
     * retry them.
     *
     * <p>A lease in the middle of a graceful handoff isn't handled specially. That only happens if its shard ended
     * during the handoff. Evicting it removes only checkpointOwner, so it passes to the worker it was being handed
     * to, but the view doesn't count it there in this run. That worker's count can be one too low until the next
     * run's scan, and on that run the lease is evicted again.
     *
     * @throws DependencyException if {@link #MAX_FAILED_LEASE_EVICTIONS_PER_RUN} or more evictions failed. It has no
     *     cause; tryEvictLease logs each failure.
     */
    public void parallelyEvictOwnedShardEndLeases(
            final List<Lease> ownedShardEndLeases, final MetricsScope metricsScope) throws DependencyException {
        // 1. Start the timer for the EvictShardEndLeases latency metric.
        final long startTime = System.currentTimeMillis();

        // 2. Remove every lease from its worker's set while it can still be found there. A successful evictLease
        //    writes the new leaseOwner and leaseCounter onto the lease, which changes its hashCode.
        ownedShardEndLeases.forEach(view::removeLeaseFromOwner);

        // 3. Evict the leases in parallel, grouped by whether each was successfully evicted.
        final Map<Boolean, List<Lease>> leasesByEvictionSuccess =
                FutureUtils.groupInParallel(ownedShardEndLeases, this::tryEvictLease, executor);

        // 4. Get the evicted leases and the failed evictions.
        final List<Lease> evictedLeases = leasesByEvictionSuccess.getOrDefault(true, Collections.emptyList());
        final List<Lease> failedEvictions = leasesByEvictionSuccess.getOrDefault(false, Collections.emptyList());

        // 5. Add the leases that weren't evicted back to their worker. evictLease didn't change them, so they go back
        //    to the same worker, and its slot stays counted.
        failedEvictions.forEach(lease -> view.addLeaseToOwner(lease, lease.actualOwner()));

        // 6. Emit metrics.
        MetricsUtil.addLatency(metricsScope, "EvictShardEndLeases", startTime, MetricsLevel.DETAILED);
        MetricsUtil.addCount(metricsScope, "ShardEndLeaseEvictions", evictedLeases.size(), MetricsLevel.SUMMARY);
        MetricsUtil.addCount(
                metricsScope, "FailedShardEndLeaseEvictions", failedEvictions.size(), MetricsLevel.SUMMARY);

        // 7. Fail the run, before any assignment, if too many evictions failed.
        if (failedEvictions.size() >= MAX_FAILED_LEASE_EVICTIONS_PER_RUN) {
            throw new DependencyException(
                    failedEvictions.size() + " of " + ownedShardEndLeases.size()
                            + " SHARD_END lease evictions failed; skipping lease assignment in this run",
                    null);
        }
    }

    /**
     * Evicts the lease, conditional on its owners being unchanged since the lease table scan.
     *
     * @return true if the lease was evicted. False means it keeps its owner, and counts as a failed eviction, either
     *     because the call threw or because its condition failed: the lease's owner changed since the scan.
     *     DynamoDBLeaseRefresher.evictLease catches that ConditionalCheckFailedException and returns false, so it
     *     doesn't reach here as an exception.
     */
    private boolean tryEvictLease(final Lease lease) {
        try {
            final boolean evicted = leaseRefresher.evictLease(lease);
            if (!evicted) {
                log.info(
                        "Did not evict SHARD_END lease {}: its owner changed since the lease table scan",
                        lease.leaseKey());
            }
            return evicted;
        } catch (final Exception e) {
            log.warn("Failed to evict SHARD_END lease {}", lease.leaseKey(), e);
            return false;
        }
    }
}
