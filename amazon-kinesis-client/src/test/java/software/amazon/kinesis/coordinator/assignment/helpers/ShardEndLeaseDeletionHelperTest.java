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

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import software.amazon.awssdk.services.cloudwatch.model.StandardUnit;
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
import software.amazon.kinesis.retrieval.kpl.ExtendedSequenceNumber;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

class ShardEndLeaseDeletionHelperTest {
    private static final String STREAM_A = "123456789012:streamA:1700000000";
    private static final String STREAM_B = "123456789012:streamB:1700000000";

    private static final StreamConfig SINGLE_STREAM = streamConfig(StreamIdentifier.singleStreamInstance("stream"));
    private static final StreamConfig MULTI_STREAM_A = streamConfig(StreamIdentifier.multiStreamInstance(STREAM_A));
    private static final StreamConfig MULTI_STREAM_B = streamConfig(StreamIdentifier.multiStreamInstance(STREAM_B));

    private LeaseCleanupManager leaseCleanupManager;
    /** Stands in for the Scheduler's map of the streams this worker tracks. */
    private Map<StreamIdentifier, StreamConfig> currentStreamConfigMap;
    /** Each stream's ShardDetector, as the Scheduler's shardDetectorProvider would return it. */
    private Map<StreamConfig, ShardDetector> shardDetectors;

    private MetricsScope metricsScope;
    private ShardEndLeaseDeletionHelper helper;

    @BeforeEach
    void setUp() {
        leaseCleanupManager = mock(LeaseCleanupManager.class);
        currentStreamConfigMap = new HashMap<>();
        shardDetectors = new HashMap<>();
        for (final StreamConfig streamConfig : Arrays.asList(SINGLE_STREAM, MULTI_STREAM_A, MULTI_STREAM_B)) {
            shardDetectors.put(streamConfig, mock(ShardDetector.class));
        }
        metricsScope = mock(MetricsScope.class);
        helper =
                new ShardEndLeaseDeletionHelper(leaseCleanupManager, true, currentStreamConfigMap, shardDetectors::get);
    }

    /** With cleanupLeasesUponShardCompletion off, SHARD_END leases are never deleted, so nothing is queued. */
    @Test
    void queue_cleanupOff_queuesNothing() {
        helper = new ShardEndLeaseDeletionHelper(
                leaseCleanupManager, false, currentStreamConfigMap, shardDetectors::get);
        track(SINGLE_STREAM);

        queue(shardEndLease("shardId-0"));

        verify(leaseCleanupManager, never()).enqueueForDeletion(any());
        verifyNoInteractions(metricsScope);
    }

    /**
     * A SHARD_END lease is queued with the deletion request ShutdownTask would build: the lease's stream, the lease, a
     * ShardInfo for it with no concurrency token, and that stream's ShardDetector.
     */
    @Test
    void queue_newShardEndLease_queuedWithFullRequest() {
        track(SINGLE_STREAM);
        final Lease lease = shardEndLease("shardId-1", "shardId-0");

        queue(lease);

        final LeasePendingDeletion queued = singleQueued();
        assertEquals(SINGLE_STREAM.streamIdentifier(), queued.streamIdentifier());
        assertSame(lease, queued.lease());
        assertSame(shardDetectors.get(SINGLE_STREAM), queued.shardDetector());
        final ShardInfo shardInfo = queued.shardInfo();
        assertEquals("shardId-1", shardInfo.shardId());
        assertEquals(Collections.singletonList("shardId-0"), shardInfo.parentShardIds());
        assertEquals(ExtendedSequenceNumber.SHARD_END, shardInfo.checkpoint());
        assertNull(shardInfo.concurrencyToken());
        assertEquals(Optional.empty(), shardInfo.streamIdentifierSerOpt());
    }

    /** A lease queued on one run isn't queued again on the next, while it's still at SHARD_END. */
    @Test
    void queue_secondRun_notQueuedAgain() {
        track(SINGLE_STREAM);
        final Lease lease = shardEndLease("shardId-0");

        queue(lease);
        queue(lease);

        verify(leaseCleanupManager, times(1)).enqueueForDeletion(any());
    }

    /**
     * A queued lease that's no longer among the SHARD_END leases has been deleted, so its key is forgotten: a lease
     * with the same key that's at SHARD_END again later is queued again.
     */
    @Test
    void queue_leaseDeletedThenKeyReturns_queuedAgain() {
        track(SINGLE_STREAM);

        queue(shardEndLease("shardId-0"));
        queue();
        queue(shardEndLease("shardId-0"));

        verify(leaseCleanupManager, times(2)).enqueueForDeletion(any());
    }

    /**
     * Across runs, the queued keys kept are those still among the SHARD_END leases, so those leases aren't queued
     * again; a new SHARD_END lease is queued; and the key of a queued lease that's no longer at SHARD_END (it was
     * deleted) is dropped, so a lease with that key is queued again if it comes back at SHARD_END.
     */
    @Test
    void queue_mixedRun_queuesOnlyNewLeasesAndForgetsDeletedOnes() {
        track(SINGLE_STREAM);
        final Lease leaseA = shardEndLease("shardId-A");
        final Lease leaseB = shardEndLease("shardId-B");
        final Lease leaseC = shardEndLease("shardId-C");

        // Run 1: A and B are new, so both are queued.
        assertEquals(keys("shardId-A", "shardId-B"), queuedKeysInRun(leaseA, leaseB));
        // Run 2: A was deleted, B is still waiting, and C is new, so only C is queued.
        assertEquals(keys("shardId-C"), queuedKeysInRun(leaseB, leaseC));
        // Run 3: A's key is back at SHARD_END. A was forgotten in run 2, so it's queued again; B and C aren't.
        assertEquals(keys("shardId-A"), queuedKeysInRun(shardEndLease("shardId-A"), leaseB, leaseC));
    }

    /**
     * A lease whose stream this worker doesn't track yet counts as a failure and isn't recorded as queued, so it's
     * queued on a later run once the stream is tracked.
     */
    @Test
    void queue_untrackedStream_countedAsFailureAndRetried() {
        final Lease lease = shardEndLease("shardId-0");

        queue(lease);
        verify(leaseCleanupManager, never()).enqueueForDeletion(any());
        verifyCounts(metricsScope, 0, 1);

        track(SINGLE_STREAM);
        final MetricsScope secondRunMetrics = mock(MetricsScope.class);
        helper.queueShardEndLeasesForDeletionIfNeeded(Collections.singletonList(lease), secondRunMetrics);
        verify(leaseCleanupManager, times(1)).enqueueForDeletion(any());
        verifyCounts(secondRunMetrics, 1, 0);
    }

    /** A lease whose queueing throws counts as a failure and isn't recorded as queued, so it's tried again next run. */
    @Test
    void queue_enqueueThrows_countedAsFailureAndRetried() {
        track(SINGLE_STREAM);
        final Lease lease = shardEndLease("shardId-0");
        doThrow(new RuntimeException("enqueue failed"))
                .doNothing()
                .when(leaseCleanupManager)
                .enqueueForDeletion(any());

        queue(lease);
        verifyCounts(metricsScope, 0, 1);

        final MetricsScope secondRunMetrics = mock(MetricsScope.class);
        helper.queueShardEndLeasesForDeletionIfNeeded(Collections.singletonList(lease), secondRunMetrics);
        verify(leaseCleanupManager, times(2)).enqueueForDeletion(any());
        verifyCounts(secondRunMetrics, 1, 0);
    }

    /** A multi-stream lease is queued with its own stream's identifier, ShardInfo stream, and ShardDetector. */
    @Test
    void queue_multiStream_usesLeasesStream() {
        track(MULTI_STREAM_A);
        track(MULTI_STREAM_B);

        queue(multiStreamShardEndLease(STREAM_B, "shardId-0"));

        final LeasePendingDeletion queued = singleQueued();
        assertEquals(MULTI_STREAM_B.streamIdentifier(), queued.streamIdentifier());
        assertSame(shardDetectors.get(MULTI_STREAM_B), queued.shardDetector());
        assertEquals("shardId-0", queued.shardInfo().shardId());
        assertEquals(Optional.of(STREAM_B), queued.shardInfo().streamIdentifierSerOpt());
    }

    /** A multi-stream lease whose stream isn't in the tracked streams counts as a failure. */
    @Test
    void queue_multiStream_streamNotTracked_failure() {
        track(MULTI_STREAM_A);

        queue(multiStreamShardEndLease(STREAM_B, "shardId-0"));

        verify(leaseCleanupManager, never()).enqueueForDeletion(any());
        verifyCounts(metricsScope, 0, 1);
    }

    /**
     * A single-stream lease's stream is the one stream a single-stream application tracks; with more than one tracked
     * stream there's no way to tell which it is, so it counts as a failure rather than guessing.
     */
    @Test
    void queue_singleStream_moreThanOneStreamTracked_failure() {
        track(SINGLE_STREAM);
        track(MULTI_STREAM_A);

        queue(shardEndLease("shardId-0"));

        verify(leaseCleanupManager, never()).enqueueForDeletion(any());
        verifyCounts(metricsScope, 0, 1);
    }

    /** The counts of leases queued and not queued in a run are emitted. */
    @Test
    void queue_metrics_reportSuccessesAndFailures() {
        track(MULTI_STREAM_A);

        queue(
                multiStreamShardEndLease(STREAM_A, "shardId-0"),
                multiStreamShardEndLease(STREAM_A, "shardId-1"),
                multiStreamShardEndLease(STREAM_B, "shardId-0"));

        verifyCounts(metricsScope, 2, 1);
    }

    /** The SHARD_END leases are only read, so an unmodifiable list works. */
    @Test
    void queue_unmodifiableInput_notModified() {
        track(SINGLE_STREAM);
        final List<Lease> shardEndLeases = Collections.unmodifiableList(Arrays.asList(shardEndLease("shardId-0")));

        assertDoesNotThrow(() -> helper.queueShardEndLeasesForDeletionIfNeeded(shardEndLeases, metricsScope));
        verify(leaseCleanupManager, times(1)).enqueueForDeletion(any());
    }

    /** After the queued keys are cleared for a new leadership term, every SHARD_END lease is queued again. */
    @Test
    void clearQueuedLeaseKeys_nextRunQueuesEverythingAgain() {
        track(SINGLE_STREAM);
        final Lease lease = shardEndLease("shardId-0");

        queue(lease);
        helper.clearQueuedLeaseKeys();
        queue(lease);

        verify(leaseCleanupManager, times(2)).enqueueForDeletion(any());
    }

    private void queue(final Lease... shardEndLeases) {
        helper.queueShardEndLeasesForDeletionIfNeeded(Arrays.asList(shardEndLeases), metricsScope);
    }

    /**
     * Runs the helper on the leases, and returns the keys of the leases it queued in that run. Leases are queued in
     * no particular order within a run, so it's a set.
     */
    private Set<String> queuedKeysInRun(final Lease... shardEndLeases) {
        clearInvocations(leaseCleanupManager);
        queue(shardEndLeases);
        final ArgumentCaptor<LeasePendingDeletion> captor = ArgumentCaptor.forClass(LeasePendingDeletion.class);
        verify(leaseCleanupManager, atLeast(0)).enqueueForDeletion(captor.capture());
        return captor.getAllValues().stream()
                .map(pending -> pending.lease().leaseKey())
                .collect(Collectors.toSet());
    }

    private static Set<String> keys(final String... leaseKeys) {
        return new HashSet<>(Arrays.asList(leaseKeys));
    }

    private void track(final StreamConfig streamConfig) {
        currentStreamConfigMap.put(streamConfig.streamIdentifier(), streamConfig);
    }

    private LeasePendingDeletion singleQueued() {
        final ArgumentCaptor<LeasePendingDeletion> captor = ArgumentCaptor.forClass(LeasePendingDeletion.class);
        verify(leaseCleanupManager, times(1)).enqueueForDeletion(captor.capture());
        return captor.getValue();
    }

    private static void verifyCounts(final MetricsScope scope, final long enqueued, final long failed) {
        verify(scope).addData("ShardEndLeaseEnqueuesForDeletion", enqueued, StandardUnit.COUNT, MetricsLevel.DETAILED);
        verify(scope)
                .addData("FailedShardEndLeaseEnqueuesForDeletion", failed, StandardUnit.COUNT, MetricsLevel.DETAILED);
    }

    private static StreamConfig streamConfig(final StreamIdentifier streamIdentifier) {
        return new StreamConfig(streamIdentifier, null);
    }

    /** A single-stream SHARD_END lease: its lease key is its shard ID. */
    private static Lease shardEndLease(final String shardId, final String... parentShardIds) {
        final Lease lease = new Lease();
        lease.leaseKey(shardId);
        lease.checkpoint(ExtendedSequenceNumber.SHARD_END);
        lease.parentShardIds(Arrays.asList(parentShardIds));
        return lease;
    }

    /** A multi-stream SHARD_END lease: its lease key is the stream identifier plus the shard ID. */
    private static MultiStreamLease multiStreamShardEndLease(final String streamIdentifier, final String shardId) {
        final MultiStreamLease lease = new MultiStreamLease();
        lease.streamIdentifier(streamIdentifier);
        lease.shardId(shardId);
        lease.leaseKey(MultiStreamLease.getLeaseKey(streamIdentifier, shardId));
        lease.checkpoint(ExtendedSequenceNumber.SHARD_END);
        return lease;
    }
}
