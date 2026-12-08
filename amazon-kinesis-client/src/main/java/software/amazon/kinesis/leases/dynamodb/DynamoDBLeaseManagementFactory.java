/*
 * Copyright 2019 Amazon.com, Inc. or its affiliates.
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

import java.time.Duration;
import java.util.Collection;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Function;

import lombok.AccessLevel;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NonNull;
import lombok.ToString;
import lombok.extern.slf4j.Slf4j;
import org.jetbrains.annotations.NotNull;
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.dynamodb.model.BillingMode;
import software.amazon.awssdk.services.dynamodb.model.Tag;
import software.amazon.awssdk.services.kinesis.KinesisAsyncClient;
import software.amazon.kinesis.annotations.KinesisClientInternalApi;
import software.amazon.kinesis.common.DdbTableConfig;
import software.amazon.kinesis.common.LeaseCleanupConfig;
import software.amazon.kinesis.common.StreamConfig;
import software.amazon.kinesis.common.StreamIdentifier;
import software.amazon.kinesis.coordinator.DeletedStreamListProvider;
import software.amazon.kinesis.coordinator.StreamInfoManager;
import software.amazon.kinesis.coordinator.streamInfo.StreamIdCacheManager;
import software.amazon.kinesis.coordinator.streamInfo.StreamIdOnboardingState;
import software.amazon.kinesis.coordinator.streamInfo.StreamInfoDAO;
import software.amazon.kinesis.coordinator.streamInfo.StreamInfoMode;
import software.amazon.kinesis.leases.HierarchicalShardSyncer;
import software.amazon.kinesis.leases.KinesisShardDetector;
import software.amazon.kinesis.leases.LeaseCleanupManager;
import software.amazon.kinesis.leases.LeaseCoordinator;
import software.amazon.kinesis.leases.LeaseManagementConfig;
import software.amazon.kinesis.leases.LeaseManagementFactory;
import software.amazon.kinesis.leases.LeaseSerializer;
import software.amazon.kinesis.leases.LeaseTableSnapshotProvider;
import software.amazon.kinesis.leases.ShardDetector;
import software.amazon.kinesis.leases.ShardInfo;
import software.amazon.kinesis.leases.ShardSyncTaskManager;
import software.amazon.kinesis.lifecycle.ShardConsumer;
import software.amazon.kinesis.metrics.MetricsFactory;

/**
 *
 */
@Slf4j
@Data
@KinesisClientInternalApi
public class DynamoDBLeaseManagementFactory implements LeaseManagementFactory {

    @NonNull
    private final KinesisAsyncClient kinesisClient;

    @NonNull
    private final DynamoDbAsyncClient dynamoDBClient;

    @NonNull
    private final String tableName;

    @NonNull
    private final String workerIdentifier;

    @NonNull
    private final ExecutorService executorService;

    @NonNull
    private final LeaseSerializer leaseSerializer;

    private final LeaseManagementConfig.WorkerUtilizationAwareAssignmentConfig workerUtilizationAwareAssignmentConfig;

    @NonNull
    private StreamConfig streamConfig;

    private Function<StreamConfig, ShardDetector> customShardDetectorProvider;

    private final long failoverTimeMillis;
    private final boolean enablePriorityLeaseAssignment;
    private final long epsilonMillis;
    private final int maxLeasesForWorker;
    private final int maxLeasesToStealAtOneTime;
    private final int maxLeaseRenewalThreads;
    private final boolean cleanupLeasesUponShardCompletion;
    private final boolean ignoreUnexpectedChildShards;
    private final long shardSyncIntervalMillis;
    private final boolean consistentReads;
    private final long listShardsBackoffTimeMillis;
    private final int maxListShardsRetryAttempts;
    private final int maxCacheMissesBeforeReload;
    private final long listShardsCacheAllowedAgeInSeconds;
    private final int cacheMissWarningModulus;
    private final long initialLeaseTableReadCapacity;
    private final long initialLeaseTableWriteCapacity;
    private final TableCreatorCallback tableCreatorCallback;
    private final Duration dynamoDbRequestTimeout;
    private final BillingMode billingMode;
    private final boolean leaseTableDeletionProtectionEnabled;
    private final boolean leaseTablePitrEnabled;
    private final Collection<Tag> tags;
    private final boolean isMultiStreamMode;
    private final LeaseCleanupConfig leaseCleanupConfig;
    private final LeaseManagementConfig.GracefulLeaseHandoffConfig gracefulLeaseHandoffConfig;
    private final long leaseAssignmentIntervalMillis;
    private final int leaseTableScanTotalSegments;

    /**
     * Shared lease table snapshot for the shard syncers this factory creates, or null to have them scan the lease
     * table. Set by the Scheduler through {@link #setLeaseTableSnapshotProvider}.
     */
    @Getter(AccessLevel.NONE)
    @EqualsAndHashCode.Exclude
    @ToString.Exclude
    private volatile LeaseTableSnapshotProvider leaseTableSnapshotProvider;

    @Deprecated
    public DynamoDBLeaseManagementFactory(
            final @NotNull KinesisAsyncClient kinesisClient,
            final @NotNull DynamoDbAsyncClient dynamoDBClient,
            final @NotNull String tableName,
            final @NotNull String workerIdentifier,
            final @NotNull ExecutorService executorService,
            final long failoverTimeMillis,
            final boolean enablePriorityLeaseAssignment,
            final long epsilonMillis,
            final int maxLeasesForWorker,
            final int maxLeasesToStealAtOneTime,
            final int maxLeaseRenewalThreads,
            final boolean cleanupLeasesUponShardCompletion,
            final boolean ignoreUnexpectedChildShards,
            final long shardSyncIntervalMillis,
            final boolean consistentReads,
            final long listShardsBackoffTimeMillis,
            final int maxListShardsRetryAttempts,
            final int maxCacheMissesBeforeReload,
            final long listShardsCacheAllowedAgeInSeconds,
            final int cacheMissWarningModulus,
            final long initialLeaseTableReadCapacity,
            final long initialLeaseTableWriteCapacity,
            final TableCreatorCallback tableCreatorCallback,
            final Duration dynamoDbRequestTimeout,
            final BillingMode billingMode,
            final boolean leaseTableDeletionProtectionEnabled,
            final boolean leaseTablePitrEnabled,
            final Collection<Tag> tags,
            final @NotNull LeaseSerializer leaseSerializer,
            final Function<StreamConfig, ShardDetector> customShardDetectorProvider,
            boolean isMultiStreamMode,
            final LeaseCleanupConfig leaseCleanupConfig,
            final LeaseManagementConfig.WorkerUtilizationAwareAssignmentConfig workerUtilizationAwareAssignmentConfig,
            final LeaseManagementConfig.GracefulLeaseHandoffConfig gracefulLeaseHandoffConfig,
            final long leaseAssignmentIntervalMillis) {
        this.kinesisClient = kinesisClient;
        this.dynamoDBClient = dynamoDBClient;
        this.tableName = tableName;
        this.workerIdentifier = workerIdentifier;
        this.executorService = executorService;
        this.failoverTimeMillis = failoverTimeMillis;
        this.enablePriorityLeaseAssignment = enablePriorityLeaseAssignment;
        this.epsilonMillis = epsilonMillis;
        this.maxLeasesForWorker = maxLeasesForWorker;
        this.maxLeasesToStealAtOneTime = maxLeasesToStealAtOneTime;
        this.maxLeaseRenewalThreads = maxLeaseRenewalThreads;
        this.cleanupLeasesUponShardCompletion = cleanupLeasesUponShardCompletion;
        this.ignoreUnexpectedChildShards = ignoreUnexpectedChildShards;
        this.shardSyncIntervalMillis = shardSyncIntervalMillis;
        this.consistentReads = consistentReads;
        this.listShardsBackoffTimeMillis = listShardsBackoffTimeMillis;
        this.maxListShardsRetryAttempts = maxListShardsRetryAttempts;
        this.maxCacheMissesBeforeReload = maxCacheMissesBeforeReload;
        this.listShardsCacheAllowedAgeInSeconds = listShardsCacheAllowedAgeInSeconds;
        this.cacheMissWarningModulus = cacheMissWarningModulus;
        this.initialLeaseTableReadCapacity = initialLeaseTableReadCapacity;
        this.initialLeaseTableWriteCapacity = initialLeaseTableWriteCapacity;
        this.tableCreatorCallback = tableCreatorCallback;
        this.dynamoDbRequestTimeout = dynamoDbRequestTimeout;
        this.billingMode = billingMode;
        this.leaseTableDeletionProtectionEnabled = leaseTableDeletionProtectionEnabled;
        this.leaseTablePitrEnabled = leaseTablePitrEnabled;
        this.leaseSerializer = leaseSerializer;
        this.customShardDetectorProvider = customShardDetectorProvider;
        this.isMultiStreamMode = isMultiStreamMode;
        this.leaseCleanupConfig = leaseCleanupConfig;
        this.tags = tags;
        this.workerUtilizationAwareAssignmentConfig = workerUtilizationAwareAssignmentConfig;
        this.gracefulLeaseHandoffConfig = gracefulLeaseHandoffConfig;
        this.leaseAssignmentIntervalMillis = leaseAssignmentIntervalMillis;
        this.leaseTableScanTotalSegments = 0;
    }

    /**
     * Constructor that accepts the full {@link LeaseManagementConfig}.
     * Preferred for internal use — new config fields are picked up automatically.
     */
    public DynamoDBLeaseManagementFactory(
            final @NotNull LeaseManagementConfig config,
            final @NotNull LeaseSerializer leaseSerializer,
            final boolean isMultiStreamMode) {
        this.kinesisClient = config.kinesisClient();
        this.dynamoDBClient = config.dynamoDBClient();
        this.tableName = config.tableName();
        this.workerIdentifier = config.workerIdentifier();
        this.executorService = config.executorService();
        this.failoverTimeMillis = config.failoverTimeMillis();
        this.enablePriorityLeaseAssignment = config.enablePriorityLeaseAssignment();
        this.epsilonMillis = config.epsilonMillis();
        this.maxLeasesForWorker = config.maxLeasesForWorker();
        this.maxLeasesToStealAtOneTime = config.maxLeasesToStealAtOneTime();
        this.maxLeaseRenewalThreads = config.maxLeaseRenewalThreads();
        this.cleanupLeasesUponShardCompletion = config.cleanupLeasesUponShardCompletion();
        this.ignoreUnexpectedChildShards = config.ignoreUnexpectedChildShards();
        this.shardSyncIntervalMillis = config.shardSyncIntervalMillis();
        this.consistentReads = config.consistentReads();
        this.listShardsBackoffTimeMillis = config.listShardsBackoffTimeInMillis();
        this.maxListShardsRetryAttempts = config.maxListShardsRetryAttempts();
        this.maxCacheMissesBeforeReload = config.maxCacheMissesBeforeReload();
        this.listShardsCacheAllowedAgeInSeconds = config.listShardsCacheAllowedAgeInSeconds();
        this.cacheMissWarningModulus = config.cacheMissWarningModulus();
        this.initialLeaseTableReadCapacity = config.initialLeaseTableReadCapacity();
        this.initialLeaseTableWriteCapacity = config.initialLeaseTableWriteCapacity();
        this.tableCreatorCallback = config.tableCreatorCallback();
        this.dynamoDbRequestTimeout = config.dynamoDbRequestTimeout();
        this.billingMode = config.billingMode();
        this.leaseTableDeletionProtectionEnabled = config.leaseTableDeletionProtectionEnabled();
        this.leaseTablePitrEnabled = config.leaseTablePitrEnabled();
        this.tags = config.tags();
        this.leaseSerializer = leaseSerializer;
        this.customShardDetectorProvider = config.customShardDetectorProvider();
        this.isMultiStreamMode = isMultiStreamMode;
        this.leaseCleanupConfig = config.leaseCleanupConfig();
        this.workerUtilizationAwareAssignmentConfig = config.workerUtilizationAwareAssignmentConfig();
        this.gracefulLeaseHandoffConfig = config.gracefulLeaseHandoffConfig();
        this.leaseAssignmentIntervalMillis = config.leaseAssignmentIntervalMillis();
        this.leaseTableScanTotalSegments = config.leaseTableScanTotalSegments();
    }

    @Override
    public LeaseCoordinator createLeaseCoordinator(@NonNull final MetricsFactory metricsFactory) {
        return createLeaseCoordinator(metricsFactory, new ConcurrentHashMap<>());
    }

    @Override
    public LeaseCoordinator createLeaseCoordinator(
            @NonNull final MetricsFactory metricsFactory,
            @NonNull final ConcurrentMap<ShardInfo, ShardConsumer> shardInfoShardConsumerMap) {
        return createLeaseCoordinator(metricsFactory, shardInfoShardConsumerMap, null);
    }

    @Override
    public LeaseCoordinator createLeaseCoordinator(
            MetricsFactory metricsFactory,
            ConcurrentMap<ShardInfo, ShardConsumer> shardInfoShardConsumerMap,
            StreamIdCacheManager streamIdCacheManager) {
        return new DynamoDBLeaseCoordinator(
                this.createLeaseRefresher(),
                workerIdentifier,
                failoverTimeMillis,
                enablePriorityLeaseAssignment,
                epsilonMillis,
                maxLeasesForWorker,
                maxLeasesToStealAtOneTime,
                maxLeaseRenewalThreads,
                initialLeaseTableReadCapacity,
                initialLeaseTableWriteCapacity,
                metricsFactory,
                workerUtilizationAwareAssignmentConfig,
                gracefulLeaseHandoffConfig,
                shardInfoShardConsumerMap,
                leaseAssignmentIntervalMillis,
                streamIdCacheManager,
                leaseTableScanTotalSegments);
    }

    /**
     * Create ShardSyncTaskManager from the streamConfig passed
     *
     * @param metricsFactory - factory to get metrics object
     * @param streamConfig - streamConfig for which ShardSyncTaskManager needs to be created
     * @param deletedStreamListProvider - store for capturing the streams which are deleted in kinesis
     * @return ShardSyncTaskManager
     */
    @Override
    public ShardSyncTaskManager createShardSyncTaskManager(
            MetricsFactory metricsFactory,
            StreamConfig streamConfig,
            DeletedStreamListProvider deletedStreamListProvider) {
        return new ShardSyncTaskManager(
                this.createShardDetector(streamConfig),
                this.createLeaseRefresher(),
                streamConfig.initialPositionInStreamExtended(),
                cleanupLeasesUponShardCompletion,
                ignoreUnexpectedChildShards,
                shardSyncIntervalMillis,
                executorService,
                new HierarchicalShardSyncer(
                        isMultiStreamMode, streamConfig.streamIdentifier().toString(), deletedStreamListProvider),
                metricsFactory);
    }

    @Override
    public ShardSyncTaskManager createShardSyncTaskManager(
            MetricsFactory metricsFactory,
            StreamConfig streamConfig,
            DeletedStreamListProvider deletedStreamListProvider,
            StreamInfoManager streamInfoManager) {
        return new ShardSyncTaskManager(
                this.createShardDetector(streamConfig),
                this.createLeaseRefresher(),
                streamConfig.initialPositionInStreamExtended(),
                cleanupLeasesUponShardCompletion,
                ignoreUnexpectedChildShards,
                shardSyncIntervalMillis,
                executorService,
                new HierarchicalShardSyncer(
                        isMultiStreamMode,
                        streamConfig.streamIdentifier().toString(),
                        deletedStreamListProvider,
                        streamInfoManager,
                        leaseTableSnapshotProvider),
                metricsFactory);
    }

    @Override
    public void setLeaseTableSnapshotProvider(final LeaseTableSnapshotProvider leaseTableSnapshotProvider) {
        this.leaseTableSnapshotProvider = leaseTableSnapshotProvider;
    }

    @Override
    public DynamoDBLeaseRefresher createLeaseRefresher() {
        final DdbTableConfig ddbTableConfig = new DdbTableConfig();
        ddbTableConfig.billingMode(billingMode);
        ddbTableConfig.readCapacity(initialLeaseTableReadCapacity);
        ddbTableConfig.writeCapacity(initialLeaseTableWriteCapacity);
        return new DynamoDBLeaseRefresher(
                tableName,
                dynamoDBClient,
                leaseSerializer,
                consistentReads,
                tableCreatorCallback,
                dynamoDbRequestTimeout,
                ddbTableConfig,
                leaseTableDeletionProtectionEnabled,
                leaseTablePitrEnabled,
                tags);
    }

    /**
     * KinesisShardDetector supports reading from service only using streamName. Support for accountId and
     * stream creation epoch is yet to be provided.
     * @param streamConfig
     * @return ShardDetector
     */
    @Override
    public ShardDetector createShardDetector(StreamConfig streamConfig) {
        return customShardDetectorProvider != null
                ? customShardDetectorProvider.apply(streamConfig)
                : new KinesisShardDetector(
                        kinesisClient,
                        streamConfig.streamIdentifier(),
                        listShardsBackoffTimeMillis,
                        maxListShardsRetryAttempts,
                        listShardsCacheAllowedAgeInSeconds,
                        maxCacheMissesBeforeReload,
                        cacheMissWarningModulus,
                        dynamoDbRequestTimeout);
    }

    /**
     * LeaseCleanupManager cleans up leases in the lease table for shards which have either expired past the
     * stream's retention period or have been completely processed.
     * @param metricsFactory
     * @return LeaseCleanupManager
     */
    @Override
    public LeaseCleanupManager createLeaseCleanupManager(MetricsFactory metricsFactory) {
        return new LeaseCleanupManager(
                createLeaseCoordinator(metricsFactory),
                metricsFactory,
                Executors.newSingleThreadScheduledExecutor(),
                cleanupLeasesUponShardCompletion,
                leaseCleanupConfig.leaseCleanupIntervalMillis(),
                leaseCleanupConfig.completedLeaseCleanupIntervalMillis(),
                leaseCleanupConfig.garbageLeaseCleanupIntervalMillis());
    }

    @Override
    public StreamIdCacheManager createStreamIdCacheManager(
            StreamInfoDAO streamInfoDAO,
            Map<StreamIdentifier, StreamConfig> currentStreamConfigMap,
            StreamIdOnboardingState streamIdOnboardingState,
            boolean isMultiStreamMode,
            MetricsFactory metricsFactory) {
        return new StreamIdCacheManager(
                Executors.newSingleThreadScheduledExecutor(),
                streamInfoDAO,
                currentStreamConfigMap,
                streamIdOnboardingState,
                isMultiStreamMode,
                metricsFactory);
    }

    @Override
    public StreamInfoManager createStreamInfoManager(
            Map<StreamIdentifier, StreamConfig> currentStreamConfigMap,
            StreamInfoDAO streamInfoDAO,
            MetricsFactory metricsFactory,
            boolean isMultiStreamMode,
            long streamInfoBackfillIntervalMillis,
            StreamInfoMode streamInfoMode,
            StreamIdOnboardingState streamIdOnboardingState) {
        return new StreamInfoManager(
                Executors.newSingleThreadScheduledExecutor(),
                currentStreamConfigMap,
                streamInfoDAO,
                metricsFactory,
                isMultiStreamMode,
                streamInfoBackfillIntervalMillis,
                streamInfoMode,
                streamIdOnboardingState);
    }
}
