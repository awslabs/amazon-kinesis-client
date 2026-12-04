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

import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import software.amazon.kinesis.annotations.KinesisClientInternalApi;
import software.amazon.kinesis.common.StreamConfig;
import software.amazon.kinesis.common.StreamIdentifier;
import software.amazon.kinesis.leases.Lease;
import software.amazon.kinesis.leases.LeaseCleanupManager;
import software.amazon.kinesis.leases.MultiStreamLease;
import software.amazon.kinesis.leases.ShardDetector;
import software.amazon.kinesis.leases.ShardInfo;
import software.amazon.kinesis.leases.exceptions.LeasePendingDeletion;
import software.amazon.kinesis.metrics.MetricsLevel;
import software.amazon.kinesis.metrics.MetricsScope;
import software.amazon.kinesis.metrics.MetricsUtil;

import static java.util.Objects.isNull;

/**
 * Queues the leader's SHARD_END leases for deletion in this worker's LeaseCleanupManager, once per lease per
 * leadership term. Lives as long as the LeaseAssignmentManager, so it remembers what it queued between runs.
 *
 * <p>A lease is usually queued in more than one LeaseCleanupManager: the ShutdownTask of the worker that finished
 * the shard queues it in that worker's LeaseCleanupManager, and the leader queues it here. During an
 * algorithm-migration deployment, the primary version Leader and the DeployingLeader both queue it. A worker that becomes
 * leader again also re-queues the leases still waiting from its last term, since its record of what it queued
 * starts empty. So the same lease can get more than one cleanupLease call. That's harmless: each call rereads the
 * lease, its children, and its parents from the lease table and acts only on what it reads, so a lease that's
 * already deleted is dropped from the queue, one that isn't ready is retried later, and a second delete of the same
 * lease does nothing. The cost is the extra lease table reads (and, for the LeaseCleanupManager's garbage check,
 * Kinesis calls) for each extra entry until the lease is deleted. The same can already happen without the leader,
 * when a lease's owner changes and the new owner's ShutdownTask queues it again; that's what lets a lease still be
 * deleted if the worker that finished its shard fails.
 *
 * <p>Not thread-safe: only the LeaseAssignmentManager's single assignment thread calls it.
 */
@Slf4j
@KinesisClientInternalApi
@RequiredArgsConstructor
public final class ShardEndLeaseDeletionHelper {
    /**
     * This worker's LeaseCleanupManager, the same instance its ShutdownTasks use. Its usual cleanup pass decides when
     * each queued lease can be deleted.
     */
    private final LeaseCleanupManager leaseCleanupManager;
    /**
     * LeaseManagementConfig's cleanupLeasesUponShardCompletion, the same setting the LeaseCleanupManager is built with.
     * It's read from the config, not the LeaseCleanupManager, so the LeaseCleanupManager's public API stays the same
     * for customers who subclass it.
     */
    private final boolean cleanupLeasesUponShardCompletion;
    /** The Scheduler's live map of the streams this worker tracks. */
    private final Map<StreamIdentifier, StreamConfig> currentStreamConfigMap;
    /** The Scheduler's ShardDetector for a stream, which LeaseCleanupManager uses to look up child shards. */
    private final Function<StreamConfig, ShardDetector> shardDetectorProvider;

    /**
     * Lease keys queued in {@link #leaseCleanupManager} in this leadership term, so each SHARD_END lease is queued
     * once (the queue doesn't skip duplicates, and its own duplicate check compares whole leases, which change on
     * every renewal). Keys of leases that are no longer at SHARD_END, because they've been deleted, are dropped each
     * run.
     */
    private final Set<String> leaseKeysQueuedForDeletion = new HashSet<>();

    /** Forgets which leases were queued, so a new leadership term starts fresh. */
    public void clearQueuedLeaseKeys() {
        leaseKeysQueuedForDeletion.clear();
    }

    /**
     * Queues every SHARD_END lease (owned or not, ready for deletion or not) that isn't already queued. The
     * LeaseCleanupManager's usual cleanup pass then deletes each one once its children have started and its parents
     * are gone, as it does for the leases this worker's ShutdownTasks queue. Needed only if
     * cleanupLeasesUponShardCompletion is on; if it's off, this logs that and queues nothing.
     *
     * <p>Leases are queued in no particular order. The cleanup pass deletes a lease only once its parents are gone, so
     * a lease queued before its parent waits for a later pass. That only delays removing rows: the slots were already
     * freed by eviction.
     *
     * <p>One lease at a time, not in parallel: queueing makes no calls. A lease that isn't queued (its stream isn't
     * tracked by this worker, or building its deletion request throws) is tried again on the next run.
     *
     * @param shardEndLeases every SHARD_END lease in this run's lease table scan
     */
    public void queueShardEndLeasesForDeletionIfNeeded(
            final List<Lease> shardEndLeases, final MetricsScope metricsScope) {
        // 1. Do nothing if SHARD_END leases are never deleted. With the setting off, the LeaseCleanupManager never
        //    deletes a completed lease, so every lease queued here would be re-queued on every cleanup pass.
        if (!cleanupLeasesUponShardCompletion) {
            log.info(
                    "Not queueing {} SHARD_END leases for deletion: cleanupLeasesUponShardCompletion is off",
                    shardEndLeases.size());
            return;
        }

        // 2. Forget the queued leases that have been deleted, and get the SHARD_END leases that aren't queued yet.
        final Collection<Lease> shardEndLeasesToQueue = reconcileQueuedLeaseKeys(shardEndLeases);

        // 3. Queue them one at a time, counting the ones that were queued. Each maps to 1 if it was queued and 0 if
        //    not, and the sum is the count.
        final int enqueueSuccesses = shardEndLeasesToQueue.stream()
                .mapToInt(lease -> tryEnqueueForDeletion(lease) ? 1 : 0)
                .sum();

        // 4. Count the ones that weren't queued (their stream isn't tracked by this worker yet, or queueing threw).
        //    They're tried again on the next run.
        final int enqueueFailures = shardEndLeasesToQueue.size() - enqueueSuccesses;

        // 5. Emit metrics.
        MetricsUtil.addCount(metricsScope, "ShardEndLeaseEnqueuesForDeletion", enqueueSuccesses, MetricsLevel.DETAILED);
        MetricsUtil.addCount(
                metricsScope, "FailedShardEndLeaseEnqueuesForDeletion", enqueueFailures, MetricsLevel.DETAILED);
    }

    /**
     * Queues the lease in {@link #leaseCleanupManager}, and records its key so it isn't queued again in this
     * leadership term.
     *
     * @return true if the lease was queued; false if its stream isn't tracked by this worker, or building its
     *     deletion request threw
     */
    private boolean tryEnqueueForDeletion(final Lease lease) {
        try {
            final LeasePendingDeletion leasePendingDeletion = leasePendingDeletionFor(lease);
            if (isNull(leasePendingDeletion)) {
                log.info(
                        "Not queueing SHARD_END lease {}: its stream isn't tracked by this worker yet",
                        lease.leaseKey());
                return false;
            }
            leaseCleanupManager.enqueueForDeletion(leasePendingDeletion);
            leaseKeysQueuedForDeletion.add(lease.leaseKey());
            return true;
        } catch (final Exception e) {
            log.warn("Failed to queue SHARD_END lease {} for deletion", lease.leaseKey(), e);
            return false;
        }
    }

    /**
     * Reconciles the queued lease keys with this run's SHARD_END leases, in two steps:
     * <ol>
     *   <li>Keeps only the queued keys that are also among this run's SHARD_END leases: the intersection of the two.
     *       The keys dropped are those of queued leases that have been deleted since the last run. SHARD_END is a
     *       lease's final checkpoint, so a queued lease that's no longer among the SHARD_END leases has been
     *       deleted.</li>
     *   <li>Returns this run's SHARD_END leases whose keys aren't queued: the difference, which are the leases to
     *       queue now.</li>
     * </ol>
     *
     * <p>The queued keys can't claim a lease is queued when the LeaseCleanupManager no longer has it. The
     * LeaseCleanupManager drops a queue entry only once its lease is gone from the lease table: it deleted the lease, or
     * found it already deleted. A lease that's gone isn't in the next run's scan, so its key is dropped here too. Any
     * other entry, including one whose cleanup threw, stays in its queue. A key can only be dropped too early, for
     * example when a scan returns a copy of the lease from before it reached SHARD_END. Then the lease is queued again
     * on a later run, which is the harmless duplicate described in the class Javadoc. A lease key is never reused while
     * it's queued, because shard IDs aren't reused within a stream, and multi-stream lease keys include the stream's
     * creation time.
     *
     * @return the SHARD_END leases that aren't queued yet
     */
    private Collection<Lease> reconcileQueuedLeaseKeys(final List<Lease> shardEndLeases) {
        // 1. Populate the map with every SHARD_END lease from this run's scan, by lease key.
        final Map<String, Lease> shardEndLeasesToQueueByKey = new HashMap<>();
        for (final Lease lease : shardEndLeases) {
            shardEndLeasesToQueueByKey.put(lease.leaseKey(), lease);
        }

        // 2. Keep the intersection: the queued keys that are still SHARD_END keys in this run. a.retainAll(b) removes
        //    every element of a that isn't also in b, so the keys removed are those of queued leases that have been
        //    deleted, and those are forgotten.
        leaseKeysQueuedForDeletion.retainAll(shardEndLeasesToQueueByKey.keySet());

        // 3. Find the difference: remove the already queued leases from the map. a.removeAll(b) removes every element
        //    of a that's also in b. keySet() is a view of the map's keys, so removing from it removes the map entries
        //    too, leaving only the SHARD_END leases whose keys aren't queued.
        shardEndLeasesToQueueByKey.keySet().removeAll(leaseKeysQueuedForDeletion);

        // 4. Return the difference: the SHARD_END leases that aren't queued yet.
        return shardEndLeasesToQueueByKey.values();
    }

    /**
     * The deletion request for a SHARD_END lease, built the way ShutdownTask builds one: the lease's stream, a
     * ShardInfo for the lease, and that stream's ShardDetector. Returns null if this worker doesn't track the lease's
     * stream; the lease is then left to the worker that finished it.
     *
     * <p>The ShardInfo is built from the lease directly rather than with
     * {@code DynamoDBLeaseCoordinator.convertLeaseToAssignment}: a lease read from the lease table has no
     * concurrency token, which that method requires, and LeaseCleanupManager doesn't use one.
     */
    private LeasePendingDeletion leasePendingDeletionFor(final Lease lease) {
        final StreamConfig streamConfig = trackedStreamConfigFor(lease);
        if (isNull(streamConfig)) {
            return null;
        }
        return new LeasePendingDeletion(
                streamConfig.streamIdentifier(), lease, shardInfoFor(lease), shardDetectorProvider.apply(streamConfig));
    }

    /** The StreamConfig of the lease's stream, or null if this worker doesn't track that stream. */
    private StreamConfig trackedStreamConfigFor(final Lease lease) {
        if (lease instanceof MultiStreamLease) {
            return currentStreamConfigMap.get(
                    StreamIdentifier.multiStreamInstance(((MultiStreamLease) lease).streamIdentifier()));
        }
        // A single-stream application tracks exactly one stream.
        return currentStreamConfigMap.size() == 1
                ? currentStreamConfigMap.values().iterator().next()
                : null;
    }

    /** A ShardInfo for the lease, with no concurrency token. */
    private static ShardInfo shardInfoFor(final Lease lease) {
        if (lease instanceof MultiStreamLease) {
            final MultiStreamLease multiStreamLease = (MultiStreamLease) lease;
            return new ShardInfo(
                    multiStreamLease.shardId(),
                    null,
                    lease.parentShardIds(),
                    lease.checkpoint(),
                    multiStreamLease.streamIdentifier(),
                    lease.hashKeyRangeForLease());
        }
        return new ShardInfo(
                lease.leaseKey(), null, lease.parentShardIds(), lease.checkpoint(), null, lease.hashKeyRangeForLease());
    }
}
