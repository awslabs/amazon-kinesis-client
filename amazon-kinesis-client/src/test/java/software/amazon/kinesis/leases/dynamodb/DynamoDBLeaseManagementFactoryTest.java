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
package software.amazon.kinesis.leases.dynamodb;

import java.util.Collections;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.kinesis.KinesisAsyncClient;
import software.amazon.awssdk.services.kinesis.model.Shard;
import software.amazon.kinesis.common.InitialPositionInStream;
import software.amazon.kinesis.common.InitialPositionInStreamExtended;
import software.amazon.kinesis.common.StreamConfig;
import software.amazon.kinesis.common.StreamIdentifier;
import software.amazon.kinesis.coordinator.streamInfo.StreamIdCacheManager;
import software.amazon.kinesis.coordinator.streamInfo.StreamIdCacheTestUtil;
import software.amazon.kinesis.coordinator.streamInfo.StreamIdOnboardingState;
import software.amazon.kinesis.leases.Lease;
import software.amazon.kinesis.leases.LeaseManagementConfig;
import software.amazon.kinesis.leases.LeaseRefresher;
import software.amazon.kinesis.leases.LeaseTableSnapshotProvider;
import software.amazon.kinesis.leases.ShardDetector;
import software.amazon.kinesis.leases.ShardObjectHelper;
import software.amazon.kinesis.leases.ShardSyncTaskManager;
import software.amazon.kinesis.metrics.NullMetricsFactory;
import software.amazon.kinesis.metrics.NullMetricsScope;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class DynamoDBLeaseManagementFactoryTest {

    private static final InitialPositionInStreamExtended LATEST =
            InitialPositionInStreamExtended.newInitialPosition(InitialPositionInStream.LATEST);
    private static final StreamIdentifier STREAM_IDENTIFIER = StreamIdentifier.singleStreamInstance("stream");
    private static final List<Shard> SHARDS = Collections.singletonList(ShardObjectHelper.newShard(
            "shardId-0",
            null,
            null,
            ShardObjectHelper.newSequenceNumberRange("1", null),
            ShardObjectHelper.newHashKeyRange(ShardObjectHelper.MIN_HASH_KEY, ShardObjectHelper.MAX_HASH_KEY)));

    private ShardDetector shardDetector;
    private LeaseRefresher leaseRefresher;
    private DynamoDBLeaseManagementFactory factory;

    @BeforeEach
    void setup() throws Exception {
        StreamIdCacheTestUtil.initializeForTest(
                mock(StreamIdCacheManager.class), StreamIdOnboardingState.NOT_ONBOARDED);
        shardDetector = mock(ShardDetector.class);
        when(shardDetector.streamIdentifier()).thenReturn(STREAM_IDENTIFIER);
        leaseRefresher = mock(LeaseRefresher.class);
        when(leaseRefresher.createLeaseIfNotExists(any(Lease.class))).thenReturn(true);

        final LeaseManagementConfig config = new LeaseManagementConfig(
                        "table", "app", mock(DynamoDbAsyncClient.class), mock(KinesisAsyncClient.class), "worker")
                .customShardDetectorProvider(streamConfig -> shardDetector);
        factory = new DynamoDBLeaseManagementFactory(config, new DynamoDBLeaseSerializer(), false);
    }

    @AfterEach
    void tearDown() {
        StreamIdCacheTestUtil.resetStreamIdCache();
    }

    /**
     * With a snapshot set, the shard syncers the factory creates read the current leases from it and don't scan the
     * lease table.
     */
    @Test
    void testCreateShardSyncTaskManager_withSnapshot_readsLeasesFromSnapshot() throws Exception {
        final LeaseTableSnapshotProvider snapshot = mock(LeaseTableSnapshotProvider.class);
        when(snapshot.getLeases()).thenReturn(Collections.emptyList());
        factory.setLeaseTableSnapshotProvider(snapshot);

        syncShards();

        verify(snapshot).getLeases();
        verify(leaseRefresher, never()).listLeases();
    }

    /** Without a snapshot, the shard syncers scan the lease table as before. */
    @Test
    void testCreateShardSyncTaskManager_withoutSnapshot_scansLeaseTable() throws Exception {
        when(leaseRefresher.listLeases()).thenReturn(Collections.emptyList());

        syncShards();

        verify(leaseRefresher).listLeases();
    }

    private void syncShards() throws Exception {
        final ShardSyncTaskManager shardSyncTaskManager = factory.createShardSyncTaskManager(
                new NullMetricsFactory(), new StreamConfig(STREAM_IDENTIFIER, LATEST), null, null);
        shardSyncTaskManager
                .hierarchicalShardSyncer()
                .checkAndCreateLeaseForNewShards(
                        shardDetector, leaseRefresher, LATEST, SHARDS, false, new NullMetricsScope(), false);
    }
}
