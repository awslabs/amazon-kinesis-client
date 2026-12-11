package software.amazon.kinesis.coordinator.assignment;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import com.amazonaws.services.dynamodbv2.local.embedded.DynamoDBEmbedded;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.MoreExecutors;
import org.jetbrains.annotations.NotNull;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.Mockito;
import software.amazon.awssdk.core.util.DefaultSdkAutoConstructList;
import software.amazon.awssdk.enhanced.dynamodb.TableSchema;
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeDefinition;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.KeySchemaElement;
import software.amazon.awssdk.services.dynamodb.model.KeyType;
import software.amazon.awssdk.services.dynamodb.model.ProvisionedThroughput;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.ScalarAttributeType;
import software.amazon.kinesis.common.DdbTableConfig;
import software.amazon.kinesis.common.StreamConfig;
import software.amazon.kinesis.common.StreamIdentifier;
import software.amazon.kinesis.coordinator.LeaderDecider;
import software.amazon.kinesis.coordinator.assignment.helpers.ShardEndLeaseDeletionHelper;
import software.amazon.kinesis.coordinator.assignment.helpers.ShardEndLeaseEvictionHelper;
import software.amazon.kinesis.coordinator.delegate.LeaseTableCoordinatorStateDAODelegate;
import software.amazon.kinesis.coordinator.migration.TableMigrationStatus;
import software.amazon.kinesis.coordinator.migration.TableMigrationStatusProvider;
import software.amazon.kinesis.coordinator.streamInfo.StreamIdCacheManager;
import software.amazon.kinesis.leases.EntityDAO;
import software.amazon.kinesis.leases.Lease;
import software.amazon.kinesis.leases.LeaseAssignmentStrategy;
import software.amazon.kinesis.leases.LeaseCleanupManager;
import software.amazon.kinesis.leases.LeaseManagementConfig;
import software.amazon.kinesis.leases.LeaseManagementConfig.WorkerMetricsTableConfig;
import software.amazon.kinesis.leases.LeaseRefresher;
import software.amazon.kinesis.leases.LeaseSerializer;
import software.amazon.kinesis.leases.ShardDetector;
import software.amazon.kinesis.leases.dynamodb.DynamoDBLeaseRefresher;
import software.amazon.kinesis.leases.dynamodb.DynamoDBLeaseSerializer;
import software.amazon.kinesis.leases.dynamodb.DynamoDBLeaseTableDao;
import software.amazon.kinesis.leases.dynamodb.TableCreatorCallback;
import software.amazon.kinesis.leases.exceptions.DependencyException;
import software.amazon.kinesis.leases.exceptions.InvalidStateException;
import software.amazon.kinesis.leases.exceptions.LeasePendingDeletion;
import software.amazon.kinesis.leases.exceptions.ProvisionedThroughputException;
import software.amazon.kinesis.metrics.NullMetricsFactory;
import software.amazon.kinesis.metrics.NullMetricsScope;
import software.amazon.kinesis.retrieval.kpl.ExtendedSequenceNumber;
import software.amazon.kinesis.segmenting.FleetSegmentingHandler;
import software.amazon.kinesis.worker.metricstats.WorkerMetricStats;
import software.amazon.kinesis.worker.metricstats.WorkerMetricStats.LeaseTableWorkerMetricStats;
import software.amazon.kinesis.worker.metricstats.WorkerMetricStatsDAO;
import software.amazon.kinesis.worker.metricstats.delegate.LegacyTableWorkerMetricStatsDAODelegate;

import static java.util.Objects.isNull;
import static java.util.Objects.nonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static software.amazon.kinesis.retrieval.kpl.ExtendedSequenceNumber.TRIM_HORIZON;

class LeaseAssignmentManagerTest {

    /** Metrics factory used by the LeaseAssignmentManager under test; tests that check metrics replace it. */
    private software.amazon.kinesis.metrics.MetricsFactory lamMetricsFactory = new NullMetricsFactory();

    @Mock
    StreamIdCacheManager streamIdCacheManager;

    private static final String TEST_LEADER_WORKER_ID = "workerId";
    private static final String TEST_TAKE_WORKER_ID = "workerIdTake";
    private static final String TEST_YIELD_WORKER_ID = "workerIdYield";
    private static final Map<String, String> TEST_VERSION_HASH = Collections.singletonMap("versionHash", "0");

    private static final String LEASE_TABLE_NAME = "leaseTable";
    private static final String WORKER_METRICS_TABLE_NAME = "workerMetrics";
    private final DynamoDbAsyncClient dynamoDbAsyncClient =
            DynamoDBEmbedded.create().dynamoDbAsyncClient();
    private LeaseManagementConfig.GracefulLeaseHandoffConfig gracefulLeaseHandoffConfig =
            LeaseManagementConfig.GracefulLeaseHandoffConfig.builder()
                    .isGracefulLeaseHandoffEnabled(false)
                    .build();
    // TODO : Use DynamoDBLockBasedLeaderDecider with LocalDDBClient.
    private LeaderDecider mockLeaderDecider;
    private ScheduledExecutorService scheduledExecutorService;
    private ScheduledFuture<Void> scheduledFuture;
    private Runnable leaseAssignmentManagerRunnable;
    private final LeaseSerializer leaseSerializer = new DynamoDBLeaseSerializer();
    private final LeaseRefresher leaseRefresher = new DynamoDBLeaseRefresher(
            LEASE_TABLE_NAME,
            dynamoDbAsyncClient,
            leaseSerializer,
            true,
            TableCreatorCallback.NOOP_TABLE_CREATOR_CALLBACK,
            LeaseManagementConfig.DEFAULT_REQUEST_TIMEOUT,
            new DdbTableConfig(),
            LeaseManagementConfig.DEFAULT_LEASE_TABLE_DELETION_PROTECTION_ENABLED,
            LeaseManagementConfig.DEFAULT_LEASE_TABLE_PITR_ENABLED,
            DefaultSdkAutoConstructList.getInstance());
    private final EntityDAO entityDAO = new DynamoDBLeaseTableDao(
            dynamoDbAsyncClient,
            LEASE_TABLE_NAME,
            leaseSerializer,
            new LeaseTableCoordinatorStateDAODelegate(
                    dynamoDbAsyncClient, LEASE_TABLE_NAME, LeaseManagementConfig.DEFAULT_REQUEST_TIMEOUT),
            Executors.newFixedThreadPool(Runtime.getRuntime().availableProcessors()),
            Runtime.getRuntime().availableProcessors());
    private WorkerMetricStatsDAO workerMetricsDAO;
    private TableMigrationStatusProvider mockProvider;
    private FleetSegmentingHandler mockSegmentingHandler;
    private LeaseCleanupManager mockLeaseCleanupManager;
    /** LeaseManagementConfig's cleanupLeasesUponShardCompletion, passed to the ShardEndLeaseDeletionHelper. */
    private boolean cleanupLeasesUponShardCompletion = true;

    private static final StreamConfig STREAM_CONFIG =
            new StreamConfig(StreamIdentifier.singleStreamInstance("stream"), null);
    /** Stands in for the Scheduler's map of tracked streams; holds the one stream of this single-stream test app. */
    private final Map<StreamIdentifier, StreamConfig> currentStreamConfigMap = new HashMap<>();

    private final ShardDetector mockShardDetector = mock(ShardDetector.class);

    @BeforeEach
    void setup() throws ProvisionedThroughputException, DependencyException {
        leaseRefresher.createLeaseTableIfNotExists();

        final WorkerMetricsTableConfig config = new WorkerMetricsTableConfig("applicationName");
        config.tableName(WORKER_METRICS_TABLE_NAME);
        mockProvider = mock(TableMigrationStatusProvider.class);
        when(mockProvider.getTableMigrationStatus()).thenReturn(TableMigrationStatus.TABLE_MIGRATION_STATUS_COMPLETE);
        workerMetricsDAO =
                new WorkerMetricStatsDAO(dynamoDbAsyncClient, config, LEASE_TABLE_NAME, 10000L, mockProvider);
        workerMetricsDAO.initialize();
        mockLeaseCleanupManager = Mockito.mock(LeaseCleanupManager.class);
        currentStreamConfigMap.put(STREAM_CONFIG.streamIdentifier(), STREAM_CONFIG);
        mockLeaderDecider = Mockito.mock(LeaderDecider.class);
        scheduledExecutorService = Mockito.mock(ScheduledExecutorService.class);
        scheduledFuture = Mockito.mock(ScheduledFuture.class);
        when(mockLeaderDecider.isLeader(any())).thenReturn(true);
        when(scheduledExecutorService.scheduleWithFixedDelay(
                        any(Runnable.class), anyLong(), anyLong(), any(TimeUnit.class)))
                .thenAnswer(invocation -> {
                    Object[] args = invocation.getArguments();
                    this.leaseAssignmentManagerRunnable = (Runnable) args[0];
                    return scheduledFuture;
                });
        when(scheduledFuture.cancel(anyBoolean())).thenReturn(true);

        initializeFleetSegmentingHandlerMocks();
    }

    @Test
    void performAssignment_yieldAndTakeWorker_validateNewLeaseAssignedToTakeWorker() throws Exception {
        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                Integer.MAX_VALUE);

        workerMetricsDAO.updateMetrics(createDummyYieldWorkerMetrics(TEST_YIELD_WORKER_ID));
        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics(TEST_TAKE_WORKER_ID));
        leaseRefresher.createLeaseIfNotExists(createDummyUnAssignedLease("something"));

        leaseAssignmentManagerRunnable.run();

        assertEquals(TEST_TAKE_WORKER_ID, leaseRefresher.listLeases().get(0).leaseOwner());
    }

    @Test
    void performAssignment_workerWithFailingWorkerMetric_assertLeaseNotAssignedToWorkerWithFailingWorkerMetric()
            throws Exception {
        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                Integer.MAX_VALUE);
        final String workerWithFailingWorkerMetricId = "WorkerIdOfFailingWorkerMetric";

        workerMetricsDAO.updateMetrics(createWorkerWithFailingWorkerMetric(workerWithFailingWorkerMetricId));
        leaseRefresher.createLeaseIfNotExists(createDummyUnAssignedLease("something1"));
        leaseRefresher.createLeaseIfNotExists(createDummyUnAssignedLease("something2"));

        leaseAssignmentManagerRunnable.run();
        assertEquals(
                0,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> workerWithFailingWorkerMetricId.equals(lease.leaseOwner()))
                        .collect(Collectors.toSet())
                        .size());
    }

    @Test
    void performAssignment_workerWithFailingWorkerMetricInPast_assertLeaseAssignment() throws Exception {
        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                Integer.MAX_VALUE);
        final String workerWithFailingWorkerMetricId = "WorkerIdOfFailingWorkerMetric";

        workerMetricsDAO.updateMetrics(createWorkerWithFailingWorkerMetricInPast(workerWithFailingWorkerMetricId));
        leaseRefresher.createLeaseIfNotExists(createDummyUnAssignedLease("something1"));
        leaseRefresher.createLeaseIfNotExists(createDummyUnAssignedLease("something2"));

        leaseAssignmentManagerRunnable.run();
        assertEquals(
                2,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> workerWithFailingWorkerMetricId.equals(lease.leaseOwner()))
                        .collect(Collectors.toSet())
                        .size());
    }

    @Test
    void performAssignment_noThroughputToWorker_assertOneLeaseTaken() throws Exception {
        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                Integer.MAX_VALUE);

        workerMetricsDAO.updateMetrics(createDummyYieldWorkerMetrics(TEST_YIELD_WORKER_ID));
        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics(TEST_TAKE_WORKER_ID));

        // 10 leases are assigned to yield worker, all have zero throughput
        for (int i = 0; i < 10; ++i) {
            final Lease lease = createDummyLease("lease" + i, TEST_YIELD_WORKER_ID);
            lease.throughputKBps(0D);
            populateLeasesInLeaseTable(lease);
        }

        leaseAssignmentManagerRunnable.run();

        assertEquals(
                9,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> TEST_YIELD_WORKER_ID.equals(lease.leaseOwner()))
                        .collect(Collectors.toSet())
                        .size());
        // Only 1 lease is expected to be taken as during zero throughput we fall back to taking 1 lease.
        assertEquals(
                1,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> TEST_TAKE_WORKER_ID.equals(lease.leaseOwner()))
                        .collect(Collectors.toSet())
                        .size());
    }

    @Test
    void performAssignment_moreLeasesThanMaxConfigured_assertSomeUnassignedLeases()
            throws ProvisionedThroughputException, InvalidStateException, DependencyException {
        final LeaseManagementConfig.WorkerUtilizationAwareAssignmentConfig config =
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20);
        createLeaseAssignmentManager(config, 100L, System::nanoTime, 2);

        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics(TEST_TAKE_WORKER_ID));
        leaseRefresher.createLeaseIfNotExists(createDummyUnAssignedLease("lease1"));
        leaseRefresher.createLeaseIfNotExists(createDummyUnAssignedLease("lease2"));
        leaseRefresher.createLeaseIfNotExists(createDummyUnAssignedLease("lease3"));

        leaseAssignmentManagerRunnable.run();
        assertEquals(
                2L,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> nonNull(lease.leaseOwner()))
                        .filter(lease -> lease.leaseOwner().equals(TEST_TAKE_WORKER_ID))
                        .count());
    }

    @Test
    void performAssignment_unAssignedAndExpiredLeasesBothAvailable_validateUnAssignedLeaseAssignedFirst()
            throws Exception {

        final Supplier<Long> mockNanoTimeProvider = Mockito.mock(Supplier.class);
        when(mockNanoTimeProvider.get())
                .thenReturn(Duration.ofMillis(100).toNanos())
                .thenReturn(Duration.ofMillis(110).toNanos());
        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(9D, 20), 1L, mockNanoTimeProvider, Integer.MAX_VALUE);

        leaseRefresher.createLeaseIfNotExists(createDummyLease("expiredLease", "random-owner"));

        // No assignment will happen as no workers not existing, but will start tracking lease for expiry
        leaseAssignmentManagerRunnable.run();

        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics(TEST_TAKE_WORKER_ID));
        leaseRefresher.createLeaseIfNotExists(createDummyUnAssignedLease("unAssignedLease"));

        leaseAssignmentManagerRunnable.run();

        assertNotEquals(
                TEST_TAKE_WORKER_ID, leaseRefresher.getLease("expiredLease").leaseOwner());
        assertEquals(
                TEST_TAKE_WORKER_ID, leaseRefresher.getLease("unAssignedLease").leaseOwner());
    }

    @Test
    void performAssignment_workerNotAboveReBalanceThresholdButAboveOperatingRange_asserReBalance() throws Exception {
        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                Integer.MAX_VALUE);

        workerMetricsDAO.updateMetrics(createDummyWorkerMetrics("Worker1", 41, 50));
        workerMetricsDAO.updateMetrics(createDummyWorkerMetrics("Worker2", 59, 50));

        final Lease lease1 = createDummyLease("lease1", "Worker2");
        lease1.throughputKBps(1000);
        final Lease lease2 = createDummyLease("lease2", "Worker2");
        lease2.throughputKBps(1);
        populateLeasesInLeaseTable(lease1, lease2);

        leaseAssignmentManagerRunnable.run();

        assertEquals(
                1,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> lease.leaseOwner().equals("Worker1"))
                        .count());
    }

    @Test
    void performAssignment_inActiveWorkerWithLowUtilizationAvailable_verifyLeaseNotAssigned()
            throws ProvisionedThroughputException, InvalidStateException, DependencyException {
        final String inActiveWorkerId = "InActiveWorker";
        workerMetricsDAO.updateMetrics(createDummyYieldWorkerMetrics(TEST_YIELD_WORKER_ID));
        // workerMetricsDAO has validation to allow expired WorkerMetricStats writes, so write directly to table
        // for test
        writeToWorkerMetricsTables(createInActiveWorkerWithNoUtilization(inActiveWorkerId));

        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(9D, 20), 1L, System::nanoTime, Integer.MAX_VALUE);

        leaseRefresher.createLeaseIfNotExists(createDummyUnAssignedLease("leaseKey1"));
        leaseRefresher.createLeaseIfNotExists(createDummyUnAssignedLease("leaseKey2"));

        leaseAssignmentManagerRunnable.run();

        assertEquals(
                2L,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> lease.leaseOwner().equals(TEST_YIELD_WORKER_ID))
                        .count());
        assertEquals(
                0L,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> lease.leaseOwner().equals(inActiveWorkerId))
                        .count());
    }

    @Test
    void performAssignment_takeAndYieldWorkers_verifyThroughoutTaken() throws Exception {
        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 10),
                Duration.ofHours(1).toMillis(),
                System::nanoTime,
                Integer.MAX_VALUE);

        workerMetricsDAO.updateMetrics(createDummyYieldWorkerMetrics(TEST_YIELD_WORKER_ID));
        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics(TEST_TAKE_WORKER_ID));

        final Lease lease1 = createDummyLease("lease1", TEST_YIELD_WORKER_ID);
        lease1.throughputKBps(100D);
        final Lease lease2 = createDummyLease("lease2", TEST_YIELD_WORKER_ID);
        lease2.throughputKBps(200D);
        final Lease lease3 = createDummyLease("lease3", TEST_YIELD_WORKER_ID);
        lease3.throughputKBps(300D);
        final Lease lease4 = createDummyLease("lease4", TEST_YIELD_WORKER_ID);
        lease4.throughputKBps(400D);

        populateLeasesInLeaseTable(lease1, lease2, lease3, lease4);

        leaseAssignmentManagerRunnable.run();

        // Yield worker has total of 1000KBps throughput assigned, based on the average will take around 17% of
        // throughput
        assertTrue(leaseRefresher.listLeases().stream()
                        .filter(lease -> lease.leaseOwner().equals(TEST_TAKE_WORKER_ID))
                        .mapToDouble(Lease::throughputKBps)
                        .sum()
                >= 100D);
    }

    @Test
    void performAssignment_takeOvershootingLease_verifySmallestLeaseTaken() throws Exception {
        workerMetricsDAO.updateMetrics(createDummyYieldWorkerMetrics(TEST_YIELD_WORKER_ID));
        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics(TEST_TAKE_WORKER_ID));

        // 3 leases. the yield worker has 90% CPU util so each lease is contributing around 30% of the total cpu.
        // The taker worker is sitting at 50%. So any one of the leases will cause throughput overshoot
        final Lease lease1 = createDummyLease("lease1", TEST_YIELD_WORKER_ID);
        lease1.throughputKBps(300D);
        final Lease lease2 = createDummyLease("lease2", TEST_YIELD_WORKER_ID);
        lease2.throughputKBps(299D);
        final Lease lease3 = createDummyLease("lease3", TEST_YIELD_WORKER_ID);
        lease3.throughputKBps(301D);
        final Lease lease4 = createDummyLease("lease4", TEST_TAKE_WORKER_ID);
        lease4.throughputKBps(3000D);
        populateLeasesInLeaseTable(lease1, lease2, lease3, lease4);

        // 1. test with the config set to false. No lease should be picked
        final LeaseManagementConfig.WorkerUtilizationAwareAssignmentConfig config =
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 10);
        config.allowThroughputOvershoot(false);
        createLeaseAssignmentManager(config, Duration.ofHours(1).toMillis(), System::nanoTime, Integer.MAX_VALUE);

        leaseAssignmentManagerRunnable.run();
        assertEquals(
                1,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> lease.leaseOwner().equals(TEST_TAKE_WORKER_ID))
                        .count());

        // 2. test with config set to true. Take one lease
        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 10),
                Duration.ofHours(1).toMillis(),
                System::nanoTime,
                Integer.MAX_VALUE);
        leaseAssignmentManagerRunnable.run();

        final List<String> leaseKeysAssignedToTakeWorker = leaseRefresher.listLeases().stream()
                .filter(lease -> lease.leaseOwner().equals(TEST_TAKE_WORKER_ID))
                .map(Lease::leaseKey)
                .collect(Collectors.toList());
        assertEquals(2, leaseKeysAssignedToTakeWorker.size());
        assertTrue(leaseKeysAssignedToTakeWorker.contains("lease4"));
        assertTrue(leaseKeysAssignedToTakeWorker.contains("lease2"));
    }

    @Test
    void performAssignment_takeAndYieldWorkerWithSeveralLeases_verifyBalancingBetweenLeases() throws Exception {

        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 10),
                Duration.ofHours(1).toMillis(),
                System::nanoTime,
                Integer.MAX_VALUE);

        workerMetricsDAO.updateMetrics(createDummyYieldWorkerMetrics(TEST_YIELD_WORKER_ID + "1"));
        workerMetricsDAO.updateMetrics(createDummyYieldWorkerMetrics(TEST_YIELD_WORKER_ID + "2"));
        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics(TEST_TAKE_WORKER_ID));

        final Lease lease1 = createDummyLease("lease1", TEST_YIELD_WORKER_ID + "1");
        final Lease lease2 = createDummyLease("lease2", TEST_YIELD_WORKER_ID + "1");
        lease2.throughputKBps(1000);

        final Lease lease3 = createDummyLease("lease3", TEST_YIELD_WORKER_ID + "2");
        final Lease lease4 = createDummyLease("lease4", TEST_YIELD_WORKER_ID + "2");
        lease4.throughputKBps(1000);

        final Lease lease5 = createDummyLease("lease5", TEST_TAKE_WORKER_ID);

        populateLeasesInLeaseTable(lease1, lease2, lease3, lease4, lease5);

        leaseAssignmentManagerRunnable.run();

        assertEquals(
                3L,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> lease.leaseOwner().equals(TEST_TAKE_WORKER_ID))
                        .count());
        assertEquals(
                2L,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> lease.leaseOwner().equals(TEST_YIELD_WORKER_ID + "1")
                                || lease.leaseOwner().equals(TEST_YIELD_WORKER_ID + "2"))
                        .count());
        assertTrue(leaseRefresher.listLeases().stream()
                .anyMatch(lease -> lease.leaseOwner().equals(TEST_YIELD_WORKER_ID + "1")));
        assertTrue(leaseRefresher.listLeases().stream()
                .anyMatch(lease -> lease.leaseOwner().equals(TEST_YIELD_WORKER_ID + "2")));
    }

    @Test
    void performAssignment_varianceBalanceFreq3_asserLoadBalancingEvery3Iteration() throws Exception {
        final LeaseManagementConfig.WorkerUtilizationAwareAssignmentConfig config =
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 10);
        config.varianceBalancingFrequency(3);
        createLeaseAssignmentManager(config, Duration.ofHours(1).toMillis(), System::nanoTime, Integer.MAX_VALUE);

        setupConditionForVarianceBalancing();
        // 1sh Run, expect re-balance
        leaseAssignmentManagerRunnable.run();
        assertEquals(
                3L,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> lease.leaseOwner().equals(TEST_TAKE_WORKER_ID))
                        .count());

        setupConditionForVarianceBalancing();
        // 2nd Run, expect no re-balance
        leaseAssignmentManagerRunnable.run();
        assertEquals(
                1L,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> lease.leaseOwner().equals(TEST_TAKE_WORKER_ID))
                        .count());

        setupConditionForVarianceBalancing();
        // 3nd Run, expect no re-balance
        leaseAssignmentManagerRunnable.run();
        assertEquals(
                1L,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> lease.leaseOwner().equals(TEST_TAKE_WORKER_ID))
                        .count());

        setupConditionForVarianceBalancing();
        // 4th Run, expect re-balance
        leaseAssignmentManagerRunnable.run();
        assertEquals(
                3L,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> lease.leaseOwner().equals(TEST_TAKE_WORKER_ID))
                        .count());

        setupConditionForVarianceBalancing();
        // 5th Run, expect no re-balance
        leaseAssignmentManagerRunnable.run();
        assertEquals(
                1L,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> lease.leaseOwner().equals(TEST_TAKE_WORKER_ID))
                        .count());
    }

    private void setupConditionForVarianceBalancing() throws Exception {

        workerMetricsDAO.updateMetrics(createDummyYieldWorkerMetrics(TEST_YIELD_WORKER_ID + "1"));
        workerMetricsDAO.updateMetrics(createDummyYieldWorkerMetrics(TEST_YIELD_WORKER_ID + "2"));
        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics(TEST_TAKE_WORKER_ID));

        final Lease lease1 = createDummyLease("lease1", TEST_YIELD_WORKER_ID + "1");
        final Lease lease2 = createDummyLease("lease2", TEST_YIELD_WORKER_ID + "1");
        lease2.throughputKBps(1000);

        final Lease lease3 = createDummyLease("lease3", TEST_YIELD_WORKER_ID + "2");
        final Lease lease4 = createDummyLease("lease4", TEST_YIELD_WORKER_ID + "2");
        lease4.throughputKBps(1000);

        final Lease lease5 = createDummyLease("lease5", TEST_TAKE_WORKER_ID);

        leaseRefresher.deleteLease(lease1);
        leaseRefresher.deleteLease(lease2);
        leaseRefresher.deleteLease(lease3);
        leaseRefresher.deleteLease(lease4);
        leaseRefresher.deleteLease(lease5);
        populateLeasesInLeaseTable(lease1, lease2, lease3, lease4, lease5);
    }

    /** The leader state is released as soon as this worker loses leadership, not when it is next elected. */
    @Test
    void performAssignment_leaderToNonLeader_clearsLeaderState() throws Exception {
        when(mockLeaderDecider.isLeader(anyString())).thenReturn(true).thenReturn(false);
        final LeaseAssignmentManager leaseAssignmentManager = createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                Duration.ofHours(1).toMillis(),
                System::nanoTime,
                Integer.MAX_VALUE);
        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics(TEST_TAKE_WORKER_ID));
        leaseRefresher.createLeaseIfNotExists(createDummyLease("lease-1", TEST_TAKE_WORKER_ID));

        // Leader: the run records the leases it saw.
        leaseAssignmentManagerRunnable.run();
        assertEquals(1, leaseAssignmentManager.getPrevRunLeasesStateSize());

        // Not leader any more: the recorded leases are dropped right away.
        leaseAssignmentManagerRunnable.run();
        assertEquals(0, leaseAssignmentManager.getPrevRunLeasesStateSize());
    }

    @Test
    void performAssignment_withLeaderSwitchOver_assertAssignmentOnlyAfterBeingLeader() throws Exception {
        when(mockLeaderDecider.isLeader(anyString())).thenReturn(false).thenReturn(true);

        final Supplier<Long> mockNanoTimeProvider = Mockito.mock(Supplier.class);
        when(mockNanoTimeProvider.get())
                .thenReturn(Duration.ofMillis(100).toNanos())
                .thenReturn(Duration.ofMillis(110).toNanos())
                .thenReturn(Duration.ofMillis(120).toNanos());
        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                1L,
                mockNanoTimeProvider,
                Integer.MAX_VALUE);

        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics(TEST_TAKE_WORKER_ID));
        leaseRefresher.createLeaseIfNotExists(createDummyUnAssignedLease("unAssignedLease"));
        leaseRefresher.createLeaseIfNotExists(createDummyLease("lease-1", "someOwner"));

        // First time call is made, the worker is not leader, no assignment
        leaseAssignmentManagerRunnable.run();

        assertFalse(leaseRefresher.listLeases().stream()
                .anyMatch(lease ->
                        lease.leaseOwner() != null && lease.leaseOwner().equals(TEST_TAKE_WORKER_ID)));

        // Second time call is made, the worker is leader, for unAssignedLease assignment is done
        leaseAssignmentManagerRunnable.run();

        assertEquals(
                TEST_TAKE_WORKER_ID, leaseRefresher.getLease("unAssignedLease").leaseOwner());
        assertEquals("someOwner", leaseRefresher.getLease("lease-1").leaseOwner());

        // Third time call is made, the worker is leader, for expiredLease assignment is done
        leaseAssignmentManagerRunnable.run();

        assertEquals(
                TEST_TAKE_WORKER_ID, leaseRefresher.getLease("unAssignedLease").leaseOwner());
        assertEquals(TEST_TAKE_WORKER_ID, leaseRefresher.getLease("lease-1").leaseOwner());
    }

    @Test
    void performAssignment_underUtilizedWorker_assertBalancingAndUnassignedLeaseAssignmentToSameWorker()
            throws Exception {
        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 10),
                Duration.ofHours(1).toMillis(),
                System::nanoTime,
                Integer.MAX_VALUE);

        workerMetricsDAO.updateMetrics(createDummyYieldWorkerMetrics(TEST_YIELD_WORKER_ID));
        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics(TEST_TAKE_WORKER_ID));

        final Lease leaseY1 = createDummyLease("leaseY1", TEST_YIELD_WORKER_ID);
        leaseY1.throughputKBps(1000);
        final Lease leaseT2 = createDummyUnAssignedLease("leaseT1");

        populateLeasesInLeaseTable(leaseY1, leaseT2);

        populateLeasesInLeaseTable(createDummyLease("leaseY2", TEST_YIELD_WORKER_ID));
        populateLeasesInLeaseTable(createDummyLease("leaseY3", TEST_YIELD_WORKER_ID));
        populateLeasesInLeaseTable(createDummyLease("leaseY5", TEST_YIELD_WORKER_ID));
        populateLeasesInLeaseTable(createDummyLease("leaseY6", TEST_YIELD_WORKER_ID));
        populateLeasesInLeaseTable(createDummyLease("leaseY7", TEST_YIELD_WORKER_ID));
        populateLeasesInLeaseTable(createDummyLease("leaseY8", TEST_YIELD_WORKER_ID));
        populateLeasesInLeaseTable(createDummyLease("leaseY9", TEST_YIELD_WORKER_ID));

        leaseAssignmentManagerRunnable.run();

        assertEquals(
                4L,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> lease.leaseOwner().equals(TEST_TAKE_WORKER_ID))
                        .count());
    }

    @Test
    void performAssignment_workerWithHotWorkerMetricButNotAboveAverage_validateRebalance()
            throws ProvisionedThroughputException, InvalidStateException, DependencyException {
        final String randomWorkerId = "randomWorkerId";
        // Setting reBalance threshold as INT_MAX which means no reBalance due to variance in utilization ratio
        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                Duration.ofHours(1).toMillis(),
                System::nanoTime,
                Integer.MAX_VALUE);

        workerMetricsDAO.updateMetrics(createWorkerWithHotWorkerMetricStats(randomWorkerId));
        final WorkerMetricStats takeWorkerStats = createDummyTakeWorkerMetrics(TEST_TAKE_WORKER_ID);
        takeWorkerStats.setMetricStats(ImmutableMap.of("C", ImmutableList.of(40D, 40D)));
        workerMetricsDAO.updateMetrics(takeWorkerStats);

        leaseRefresher.createLeaseIfNotExists(createDummyLease("leaseKey1", randomWorkerId));
        leaseRefresher.createLeaseIfNotExists(createDummyLease("leaseKey2", randomWorkerId));
        leaseRefresher.createLeaseIfNotExists(createDummyLease("leaseKey3", randomWorkerId));
        leaseRefresher.createLeaseIfNotExists(createDummyLease("leaseKey4", randomWorkerId));
        leaseRefresher.createLeaseIfNotExists(createDummyLease("leaseKey5", randomWorkerId));
        leaseRefresher.createLeaseIfNotExists(createDummyLease("leaseKey6", randomWorkerId));

        leaseAssignmentManagerRunnable.run();

        assertEquals(
                5,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> lease.leaseOwner().equals(randomWorkerId))
                        .count());
        assertEquals(
                1,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> lease.leaseOwner().equals(TEST_TAKE_WORKER_ID))
                        .count());
    }

    @Test
    void performAssignment_yieldWorkerWithSingleLease_assertReBalance() throws Exception {
        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                Duration.ofHours(1).toMillis(),
                System::nanoTime,
                Integer.MAX_VALUE);
        workerMetricsDAO.updateMetrics(createDummyYieldWorkerMetrics(TEST_YIELD_WORKER_ID));
        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics(TEST_TAKE_WORKER_ID));

        final Lease lease1 = createDummyLease("lease1", TEST_YIELD_WORKER_ID);
        lease1.throughputKBps(5);
        final Lease lease2 = createDummyLease("lease2", TEST_TAKE_WORKER_ID);
        lease2.throughputKBps(30);
        populateLeasesInLeaseTable(lease1, lease2);

        leaseAssignmentManagerRunnable.run();

        assertEquals(
                2L,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> lease.leaseOwner().equals(TEST_TAKE_WORKER_ID))
                        .count());

        assertEquals(
                0L,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> lease.leaseOwner().equals(TEST_YIELD_WORKER_ID))
                        .count());
    }

    @Test
    void performAssignment_continuousFailure_assertLeadershipRelease() throws Exception {
        final Supplier<Long> mockFailingNanoTimeProvider = Mockito.mock(Supplier.class);
        when(mockFailingNanoTimeProvider.get()).thenThrow(new RuntimeException("IAmAlwaysFailing"));

        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                Duration.ofHours(1).toMillis(),
                mockFailingNanoTimeProvider,
                Integer.MAX_VALUE);

        leaseAssignmentManagerRunnable.run();
        verify(mockLeaderDecider, times(0)).releaseLeadershipIfHeld();
        leaseAssignmentManagerRunnable.run();
        verify(mockLeaderDecider, times(0)).releaseLeadershipIfHeld();
        leaseAssignmentManagerRunnable.run();
        // After 3 failures, leadership is expected to be released.
        verify(mockLeaderDecider, times(1)).releaseLeadershipIfHeld();
    }

    private void populateLeasesInLeaseTable(Lease... leases) throws Exception {
        for (Lease lease : leases) {
            leaseRefresher.createLeaseIfNotExists(lease);
        }
    }

    @Test
    void performAssignment_onError_assertLeadershipRelease() throws Exception {
        final Supplier<Long> mockFailingNanoTimeProvider = Mockito.mock(Supplier.class);
        when(mockFailingNanoTimeProvider.get()).thenThrow(new OutOfMemoryError("IAmAlwaysFailing"));

        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                Duration.ofHours(1).toMillis(),
                mockFailingNanoTimeProvider,
                Integer.MAX_VALUE);

        leaseAssignmentManagerRunnable.run();
        // After 1 error, leadership is expected to be released.
        verify(mockLeaderDecider, times(1)).releaseLeadershipIfHeld();
    }

    @Test
    void startStopValidation_sanity()
            throws InterruptedException, ProvisionedThroughputException, InvalidStateException, DependencyException {
        final LeaseAssignmentManager leaseAssignmentManager = createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                Duration.ofHours(1).toMillis(),
                System::nanoTime,
                Integer.MAX_VALUE);

        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics(TEST_TAKE_WORKER_ID));
        leaseRefresher.createLeaseIfNotExists(createDummyUnAssignedLease("something"));

        leaseAssignmentManagerRunnable.run();

        when(scheduledFuture.isDone()).thenReturn(true);
        leaseAssignmentManager.stop();

        verify(scheduledFuture).cancel(anyBoolean());
        // Validate the assignment did happen
        assertEquals(TEST_TAKE_WORKER_ID, leaseRefresher.listLeases().get(0).leaseOwner());
    }

    @Test
    void performAssignment_staleWorkerMetricsEntries_assertCleaning() throws Exception {
        LeaseManagementConfig.WorkerUtilizationAwareAssignmentConfig config =
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20);

        config.staleWorkerMetricsEntryCleanupDuration(Duration.ofHours(60));
        createLeaseAssignmentManager(config, Duration.ofHours(1).toMillis(), System::nanoTime, Integer.MAX_VALUE);
        // Non expired workerMetrics
        writeToWorkerMetricsTables(createDummyTakeWorkerMetrics(TEST_TAKE_WORKER_ID));

        final WorkerMetricStats.LeaseTableWorkerMetricStats expiredWorkerStats =
                createDummyYieldWorkerMetrics(TEST_YIELD_WORKER_ID);
        expiredWorkerStats.setLastUpdateTime(
                Instant.now().minus(100, ChronoUnit.HOURS).getEpochSecond());
        // expired workerMetrics
        writeToWorkerMetricsTables(expiredWorkerStats);

        leaseAssignmentManagerRunnable.run();

        assertEquals(1, workerMetricsDAO.getAllWorkerMetricStats().size());
        assertEquals(
                TEST_TAKE_WORKER_ID,
                workerMetricsDAO.getAllWorkerMetricStats().get(0).getWorkerId());
    }

    @Test
    void performAssignment_testRetryBehaviorForLeaseRefresher()
            throws ProvisionedThroughputException, InvalidStateException, DependencyException {
        final EntityDAO mockedentiEntityDAO = Mockito.mock(EntityDAO.class);

        when(mockedentiEntityDAO.scanEntities(any())).thenThrow(new RuntimeException());

        createLeaseAssignmentManagerWithStrategy(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                Integer.MAX_VALUE,
                leaseRefresher,
                mockedentiEntityDAO,
                workerMetricsDAO,
                LeaseAssignmentStrategy.WORKER_UTILIZATION_AWARE);

        leaseAssignmentManagerRunnable.run();

        verify(mockedentiEntityDAO, times(2)).scanEntities(any());
    }

    @Test
    void performAssignment_testRetryBehaviorForWorkerMetricsDAO()
            throws ProvisionedThroughputException, InvalidStateException, DependencyException {
        when(mockProvider.getTableMigrationStatus()).thenReturn(TableMigrationStatus.TABLE_MIGRATION_STATUS_DEPLOYED);
        final WorkerMetricStatsDAO mockedWorkerMetricsDAO = Mockito.mock(WorkerMetricStatsDAO.class);

        final LegacyTableWorkerMetricStatsDAODelegate mockDelegate =
                Mockito.mock(LegacyTableWorkerMetricStatsDAODelegate.class);
        when(mockedWorkerMetricsDAO.getLegacyTableDaoDelegate()).thenReturn(mockDelegate);

        when(mockDelegate.getAllWorkerMetricStats()).thenThrow(new RuntimeException());

        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                Integer.MAX_VALUE,
                leaseRefresher,
                mockedWorkerMetricsDAO);

        leaseAssignmentManagerRunnable.run();

        verify(mockDelegate, times(2)).getAllWorkerMetricStats();
    }

    @Test
    void performAssignment_invalidLeaseInTable_validateAssignmentDoesNotFail() throws Exception {
        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                Integer.MAX_VALUE);
        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics(TEST_TAKE_WORKER_ID));
        leaseRefresher.createLeaseIfNotExists(createDummyUnAssignedLease("validLeaseKey"));

        // This lease fails to deserialize as it does not have required parameters still the assignment
        // does not fail and gracefully handle this.
        createAndPutBadLeaseEntryInTable("badLeaseKey");

        leaseAssignmentManagerRunnable.run();

        assertEquals(
                TEST_TAKE_WORKER_ID, leaseRefresher.getLease("validLeaseKey").leaseOwner());
    }

    @Test
    void performAssignment_invalidWorkerMetricsEntry_validateAssignmentDoesNotFail() throws Exception {
        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                Integer.MAX_VALUE);
        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics(TEST_TAKE_WORKER_ID));
        leaseRefresher.createLeaseIfNotExists(createDummyUnAssignedLease("leaseKey"));

        // This lease fails to deserialize as it does not have required parameters still the assignment
        // does not fail and gracefully handle this.
        createAndPutBadWorkerMetricsEntryInTable("badWorkerId");

        leaseAssignmentManagerRunnable.run();

        assertEquals(TEST_TAKE_WORKER_ID, leaseRefresher.getLease("leaseKey").leaseOwner());
    }

    @Test
    void performAssignment_testAssignmentHandlingForDifferentPendingCheckpointStatesLeases() throws Exception {
        final long leaseDurationMillis = 100;
        final long currentTimeMillis = 10000;

        final Supplier<Long> mockNanoTimeProvider = Mockito.mock(Supplier.class);
        when(mockNanoTimeProvider.get())
                .thenReturn(Duration.ofMillis(currentTimeMillis).toNanos());

        gracefulLeaseHandoffConfig =
                LeaseManagementConfig.GracefulLeaseHandoffConfig.builder().build();
        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                leaseDurationMillis,
                mockNanoTimeProvider,
                Integer.MAX_VALUE);

        workerMetricsDAO.updateMetrics(createDummyYieldWorkerMetrics(TEST_YIELD_WORKER_ID));
        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics(TEST_TAKE_WORKER_ID));

        final Lease lease1 = createDummyLease("lease1", TEST_YIELD_WORKER_ID);
        lease1.throughputKBps(5D);
        final Lease lease2 = createDummyLease("lease2", TEST_YIELD_WORKER_ID);
        lease2.throughputKBps(30D);
        populateLeasesInLeaseTable(lease1, lease2);

        // 1: Check one lease is marked for pending shutdown
        leaseAssignmentManagerRunnable.run();
        assertEquals(
                1,
                leaseRefresher.listLeases().stream()
                        .filter(l -> TEST_YIELD_WORKER_ID.equals(l.checkpointOwner()))
                        .count());
        final Lease l1 = leaseRefresher.listLeases().stream()
                .filter(l -> TEST_YIELD_WORKER_ID.equals(l.checkpointOwner()))
                .findFirst()
                .get();

        // 2. This is a no-op because pending checkpoint is not expired
        leaseAssignmentManagerRunnable.run();
        assertEquals(
                1,
                leaseRefresher.listLeases().stream()
                        .filter(l -> TEST_YIELD_WORKER_ID.equals(l.checkpointOwner()))
                        .count());
        final Lease l2 = leaseRefresher.listLeases().stream()
                .filter(l -> TEST_YIELD_WORKER_ID.equals(l.checkpointOwner()))
                .findFirst()
                .get();
        assertEquals(l1.leaseKey(), l2.leaseKey());

        // 3. Fast-forward the time to expire the lease. There should be no lease in pending checkpoint state
        final long newTimeMillis = leaseDurationMillis
                + gracefulLeaseHandoffConfig.gracefulLeaseHandoffTimeoutMillis()
                + TimeUnit.NANOSECONDS.toMillis(currentTimeMillis)
                + 100000;
        when(mockNanoTimeProvider.get())
                .thenReturn(Duration.ofMillis(newTimeMillis).toNanos());
        // Renew the lease2 as time is fast forwarded so the lease2 which is assigned to yield worker does not get
        // assigned to takeWorker. Otherwise the lease1 assigned to takeWorker is assigned back to yield worker as
        // after assignment of expired lease lease takeWorker is more on CPU.
        leaseRefresher.renewLease(lease2);
        leaseAssignmentManagerRunnable.run();
        assertEquals(
                0,
                leaseRefresher.listLeases().stream()
                        .filter(l -> l.checkpointOwner() != null)
                        .count());
    }

    @Test
    void performAssignment_expiredLeasesButPendingCheckpointNotExpiredLease_validateItIsAssigned() throws Exception {
        final Supplier<Long> mockNanoTimeProvider = Mockito.mock(Supplier.class);
        when(mockNanoTimeProvider.get())
                .thenReturn(Duration.ofMillis(100).toNanos())
                .thenReturn(Duration.ofMillis(110).toNanos());
        gracefulLeaseHandoffConfig = LeaseManagementConfig.GracefulLeaseHandoffConfig.builder()
                .gracefulLeaseHandoffTimeoutMillis(30000)
                .build();
        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(9D, 20), 1L, mockNanoTimeProvider, Integer.MAX_VALUE);

        final Lease expireLease = createDummyLease("expiredLease", "random-owner");
        // LAM will add a timeout one pending checkpoint when it sees this attribute.
        expireLease.checkpointOwner("another-random-owner");
        leaseRefresher.createLeaseIfNotExists(expireLease);

        // run one so lease is tracked but since there is no worker participating in lease assignment yet we don't
        // assign it.
        leaseAssignmentManagerRunnable.run();
        assertNotEquals(
                TEST_TAKE_WORKER_ID, leaseRefresher.getLease("expiredLease").leaseOwner());

        // add a host now
        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics(TEST_TAKE_WORKER_ID));
        leaseAssignmentManagerRunnable.run();
        assertEquals(
                TEST_TAKE_WORKER_ID, leaseRefresher.getLease("expiredLease").leaseOwner());
    }

    @Test
    void loadInMemoryStorageView_testDefaultWorkerMetricTakeLeasesUtilRatioCalculation() throws Exception {
        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                Integer.MAX_VALUE);

        final WorkerMetricStats workerMetrics1 = createDummyDefaultWorkerMetrics("worker1");
        final WorkerMetricStats workerMetrics2 = createDummyTakeWorkerMetrics("worker2");

        workerMetricsDAO.updateMetrics(workerMetrics1);
        workerMetricsDAO.updateMetrics(workerMetrics2);

        populateLeasesInLeaseTable(
                createDummyUnAssignedLease("lease1"),
                createDummyUnAssignedLease("lease2"),
                createDummyUnAssignedLease("lease3"),
                createDummyLease("lease6", workerMetrics2.getWorkerId()));

        leaseAssignmentManagerRunnable.run();

        assertEquals(
                3,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> lease.leaseOwner().equals(workerMetrics1.getWorkerId()))
                        .count());

        assertEquals(
                1,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> lease.leaseOwner().equals(workerMetrics2.getWorkerId()))
                        .count());
    }

    @Test
    void loadInMemoryStorageView_assertNoLeasesTakenFromOptimallyUtilizedDefaultWorkerMetricWorker() throws Exception {
        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                Integer.MAX_VALUE);

        final WorkerMetricStats workerMetrics1 = createDummyDefaultWorkerMetrics("worker1");
        final WorkerMetricStats workerMetrics2 = createDummyTakeWorkerMetrics("worker2");

        workerMetricsDAO.updateMetrics(workerMetrics1);
        workerMetricsDAO.updateMetrics(workerMetrics2);

        final Lease lease1 = createDummyLease("lease1", workerMetrics1.getWorkerId());
        lease1.throughputKBps(100D);
        final Lease lease2 = createDummyLease("lease2", workerMetrics1.getWorkerId());
        lease2.throughputKBps(200D);
        final Lease lease3 = createDummyLease("lease3", workerMetrics2.getWorkerId());
        lease3.throughputKBps(300D);
        final Lease lease4 = createDummyLease("lease4", workerMetrics2.getWorkerId());
        lease4.throughputKBps(400D);

        populateLeasesInLeaseTable(lease1, lease2, lease3, lease4);

        leaseAssignmentManagerRunnable.run();

        assertEquals(
                2,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> lease.leaseOwner().equals(workerMetrics1.getWorkerId()))
                        .count());

        assertEquals(
                2,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> lease.leaseOwner().equals(workerMetrics2.getWorkerId()))
                        .count());
    }

    @Test
    void loadInMemoryStorageView_assertNoLeasesTakenWhenDefaultWorkerMetricAndCPUWorkerMetricWorkersAreOverloaded()
            throws Exception {
        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                Integer.MAX_VALUE);

        final WorkerMetricStats workerMetrics1 = createDummyDefaultWorkerMetrics("worker1");
        final WorkerMetricStats workerMetrics2 = createDummyYieldWorkerMetrics("worker2");

        workerMetricsDAO.updateMetrics(workerMetrics1);
        workerMetricsDAO.updateMetrics(workerMetrics2);

        final Lease lease1 = createDummyLease("lease1", workerMetrics1.getWorkerId());
        final Lease lease2 = createDummyLease("lease2", workerMetrics2.getWorkerId());

        populateLeasesInLeaseTable(lease1, lease2);

        leaseAssignmentManagerRunnable.run();

        assertEquals(
                1,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> lease.leaseOwner().equals(workerMetrics1.getWorkerId()))
                        .count());

        assertEquals(
                1,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> lease.leaseOwner().equals(workerMetrics2.getWorkerId()))
                        .count());
    }

    //    @Test
    void loadInMemoryStorageView_assertLeasesAreTakenWhenDefaultWorkerMetricWorkerIsOverloaded() throws Exception {
        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                Integer.MAX_VALUE);

        final WorkerMetricStats workerMetrics1 = createDummyDefaultWorkerMetrics("worker1");
        final WorkerMetricStats workerMetrics2 = createDummyTakeWorkerMetrics("worker2");

        workerMetricsDAO.updateMetrics(workerMetrics1);
        workerMetricsDAO.updateMetrics(workerMetrics2);

        final Lease lease1 = createDummyLease("lease1", workerMetrics1.getWorkerId());
        lease1.throughputKBps(1000D);
        final Lease lease2 = createDummyLease("lease2", workerMetrics1.getWorkerId());
        lease2.throughputKBps(1000D);
        final Lease lease3 = createDummyLease("lease3", workerMetrics2.getWorkerId());
        lease3.throughputKBps(1D);
        final Lease lease4 = createDummyLease("lease4", workerMetrics2.getWorkerId());
        lease4.throughputKBps(1D);

        populateLeasesInLeaseTable(lease1, lease2, lease3, lease4);
        leaseAssignmentManagerRunnable.run();

        assertEquals(
                1,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> lease.leaseOwner().equals(workerMetrics1.getWorkerId()))
                        .count());

        assertEquals(
                3,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> lease.leaseOwner().equals(workerMetrics2.getWorkerId()))
                        .count());

        assertEquals(
                1000D,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> lease.leaseOwner().equals(workerMetrics1.getWorkerId()))
                        .mapToDouble(Lease::throughputKBps)
                        .sum());

        assertEquals(
                1002D,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> lease.leaseOwner().equals(workerMetrics2.getWorkerId()))
                        .mapToDouble(Lease::throughputKBps)
                        .sum());
    }

    //    @Test
    void loadInMemoryStorageView_assertLeasesAreBalancedWhenDefaultWorkerMetricWorkerIsOverloadedWithMultipleRuns()
            throws Exception {
        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                Integer.MAX_VALUE);

        final WorkerMetricStats workerMetrics1 = createDummyDefaultWorkerMetrics("worker1");
        final WorkerMetricStats workerMetrics2 = createDummyTakeWorkerMetrics("worker2");

        workerMetricsDAO.updateMetrics(workerMetrics1);
        workerMetricsDAO.updateMetrics(workerMetrics2);

        final Lease lease1 = createDummyLease("lease1", workerMetrics1.getWorkerId());
        lease1.throughputKBps(1000D);
        final Lease lease2 = createDummyLease("lease2", workerMetrics1.getWorkerId());
        lease2.throughputKBps(1000D);
        final Lease lease3 = createDummyLease("lease3", workerMetrics2.getWorkerId());
        lease3.throughputKBps(1D);
        final Lease lease4 = createDummyLease("lease4", workerMetrics2.getWorkerId());
        lease4.throughputKBps(1D);

        populateLeasesInLeaseTable(lease1, lease2, lease3, lease4);
        leaseAssignmentManagerRunnable.run();
        leaseAssignmentManagerRunnable.run();
        leaseAssignmentManagerRunnable.run();

        assertEquals(
                1,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> lease.leaseOwner().equals(workerMetrics1.getWorkerId()))
                        .count());

        assertEquals(
                3,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> lease.leaseOwner().equals(workerMetrics2.getWorkerId()))
                        .count());

        assertEquals(
                1000D,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> lease.leaseOwner().equals(workerMetrics1.getWorkerId()))
                        .mapToDouble(Lease::throughputKBps)
                        .sum());

        assertEquals(
                1002D,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> lease.leaseOwner().equals(workerMetrics2.getWorkerId()))
                        .mapToDouble(Lease::throughputKBps)
                        .sum());
    }

    private void createAndPutBadWorkerMetricsEntryInTable(final String workerId) {
        final PutItemRequest putItemRequest = PutItemRequest.builder()
                .tableName(WORKER_METRICS_TABLE_NAME)
                .item(ImmutableMap.of(
                        "leaseKey", AttributeValue.builder().s(workerId).build()))
                .build();

        dynamoDbAsyncClient.putItem(putItemRequest);
    }

    private void createAndPutBadLeaseEntryInTable(final String leaseKey) {
        final PutItemRequest putItemRequest = PutItemRequest.builder()
                .tableName(LEASE_TABLE_NAME)
                .item(ImmutableMap.of(
                        "leaseKey", AttributeValue.builder().s(leaseKey).build()))
                .build();

        dynamoDbAsyncClient.putItem(putItemRequest);
    }

    @Test
    void testLeaseAssignmentSchedulingWithDefaultInterval() {
        long failoverTimeMillis = 1000L;
        ScheduledExecutorService mockExecutor = Mockito.mock(ScheduledExecutorService.class);

        LeaseAssignmentManager leaseAssignmentManager = new LeaseAssignmentManager(
                leaseRefresher,
                mockLeaderDecider,
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                TEST_LEADER_WORKER_ID,
                failoverTimeMillis,
                new NullMetricsFactory(),
                mockExecutor,
                System::nanoTime,
                Integer.MAX_VALUE,
                gracefulLeaseHandoffConfig,
                LeaseAssignmentStrategy.WORKER_UTILIZATION_AWARE,
                2 * failoverTimeMillis,
                streamIdCacheManager,
                Mockito.mock(LAMDataManager.class),
                mockSegmentingHandler,
                new ShardEndLeaseDeletionHelper(
                        mockLeaseCleanupManager,
                        cleanupLeasesUponShardCompletion,
                        currentStreamConfigMap,
                        streamConfig -> streamConfig == STREAM_CONFIG ? mockShardDetector : null));

        leaseAssignmentManager.start();

        verify(mockExecutor)
                .scheduleWithFixedDelay(
                        any(Runnable.class), eq(0L), eq(2 * failoverTimeMillis), eq(TimeUnit.MILLISECONDS));
    }

    @ParameterizedTest
    @CsvSource({
        "1000, 500", // leaseAssignmentInterval smaller than failover
        "1000, 1000", // leaseAssignmentInterval equal to failover
        "1000, 2000", // leaseAssignmentInterval larger than failover
    })
    void testLeaseAssignmentWithDifferentIntervals(long failoverTimeMillis, long leaseAssignmentIntervalMillis) {
        ScheduledExecutorService mockExecutor = Mockito.mock(ScheduledExecutorService.class);

        LeaseAssignmentManager leaseAssignmentManager = new LeaseAssignmentManager(
                leaseRefresher,
                mockLeaderDecider,
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                TEST_LEADER_WORKER_ID,
                failoverTimeMillis,
                new NullMetricsFactory(),
                mockExecutor,
                System::nanoTime,
                Integer.MAX_VALUE,
                gracefulLeaseHandoffConfig,
                LeaseAssignmentStrategy.WORKER_UTILIZATION_AWARE,
                leaseAssignmentIntervalMillis,
                streamIdCacheManager,
                Mockito.mock(LAMDataManager.class),
                mockSegmentingHandler,
                new ShardEndLeaseDeletionHelper(
                        mockLeaseCleanupManager,
                        cleanupLeasesUponShardCompletion,
                        currentStreamConfigMap,
                        streamConfig -> streamConfig == STREAM_CONFIG ? mockShardDetector : null));

        leaseAssignmentManager.start();

        verify(mockExecutor)
                .scheduleWithFixedDelay(
                        any(Runnable.class), eq(0L), eq(leaseAssignmentIntervalMillis), eq(TimeUnit.MILLISECONDS));
    }

    /**
     * The deploying leader should not assign expired or unassigned leases. This is handled by the current leader.
     * @throws Exception
     */
    @Test
    void performAssignment_deployingLeader_doesNotAssignUnassignedLeases() throws Exception {
        when(mockSegmentingHandler.isPrimaryVersionLeader()).thenReturn(false);

        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                Integer.MAX_VALUE);

        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics(TEST_TAKE_WORKER_ID));
        final WorkerMetricStats oldWorker = createDummyTakeWorkerMetrics("oldWorker");
        oldWorker.setProperties(Collections.singletonMap("versionHash", "differentHash"));
        workerMetricsDAO.updateMetrics(oldWorker);

        leaseRefresher.createLeaseIfNotExists(createDummyUnAssignedLease("lease1"));
        leaseRefresher.createLeaseIfNotExists(createDummyUnAssignedLease("lease2"));

        leaseAssignmentManagerRunnable.run();

        assertEquals(
                0L,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> TEST_TAKE_WORKER_ID.equals(lease.leaseOwner()))
                        .count());
        assertEquals(
                0L,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> "oldWorker".equals(lease.leaseOwner()))
                        .count());
    }

    /**
     * The run reads isPrimaryVersionLeader() once and every step uses that answer. Here a later call would say
     * "deploying", but the run started as the current leader, so both expired leases still go out fleet-wide.
     */
    @Test
    void performAssignment_readsPrimaryVersionOncePerRun() throws Exception {
        when(mockSegmentingHandler.isPrimaryVersionLeader()).thenReturn(true, false);

        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                Integer.MAX_VALUE);

        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics(TEST_TAKE_WORKER_ID));
        final WorkerMetricStats otherWorker = createDummyTakeWorkerMetrics("otherWorker");
        otherWorker.setProperties(Collections.singletonMap("versionHash", "differentHash"));
        workerMetricsDAO.updateMetrics(otherWorker);

        leaseRefresher.createLeaseIfNotExists(createDummyUnAssignedLease("lease1"));
        leaseRefresher.createLeaseIfNotExists(createDummyUnAssignedLease("lease2"));

        leaseAssignmentManagerRunnable.run();

        Mockito.verify(mockSegmentingHandler, Mockito.times(1)).isPrimaryVersionLeader();
        assertTrue(leaseRefresher.listLeases().stream().allMatch(lease -> lease.leaseOwner() != null));
        assertTrue(leaseRefresher.listLeases().stream().anyMatch(lease -> "otherWorker".equals(lease.leaseOwner())));
    }

    /** A run reports whether it was a current Leader run or a DeployingLeader run. */
    @Test
    void performAssignment_segmentingEnabled_reportsRunRole() throws Exception {
        final software.amazon.kinesis.metrics.MetricsScope scope = captureLamMetrics();
        when(mockSegmentingHandler.isEnabled()).thenReturn(true);
        when(mockSegmentingHandler.isPrimaryVersionLeader()).thenReturn(false);
        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                Integer.MAX_VALUE);
        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics(TEST_TAKE_WORKER_ID));

        leaseAssignmentManagerRunnable.run();

        Mockito.verify(scope).addData(eq("DeployingLeaderRuns"), eq(1.0), any(), any());
        Mockito.verify(scope, Mockito.never()).addData(eq("PrimaryLeaderRuns"), Mockito.anyDouble(), any(), any());
    }

    /**
     * Deploying leader reports only its own segment: workers on its own fresh hash. Reassignments are reported under
     * the deploying-version name.
     */
    @Test
    void performAssignment_deployingLeader_reportsWorkersPerVersionAndReassignments() throws Exception {
        final software.amazon.kinesis.metrics.MetricsScope scope = captureLamMetrics();
        when(mockSegmentingHandler.isEnabled()).thenReturn(true);
        when(mockSegmentingHandler.isPrimaryVersionLeader()).thenReturn(false);
        stubVersionFilters(Collections.singleton("newWorker"), Collections.singleton("oldWorker"));
        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                Integer.MAX_VALUE);
        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics("newWorker"));
        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics("oldWorker"));

        leaseAssignmentManagerRunnable.run();

        Mockito.verify(scope).addData(eq("NumWorkersOnDeployingVersion"), eq(1.0), any(), any());
        Mockito.verify(scope, Mockito.never())
                .addData(eq("NumWorkersOnPrimaryVersion"), Mockito.anyDouble(), any(), any());
        Mockito.verify(scope).addData(eq("NumOfLeaseReassignmentsDeployingVersion"), Mockito.anyDouble(), any(), any());
        Mockito.verify(scope, Mockito.never())
                .addData(eq("NumOfLeaseReassignmentsPrimaryVersion"), Mockito.anyDouble(), any(), any());
    }

    /**
     * Current leader reports only its own segment: workers on its hash plus workers with no or a stale hash. Workers
     * on another fresh hash belong to the deploying leader, which reports them.
     */
    @Test
    void performAssignment_primaryLeader_reportsWorkersPerVersionAndReassignments() throws Exception {
        final software.amazon.kinesis.metrics.MetricsScope scope = captureLamMetrics();
        when(mockSegmentingHandler.isEnabled()).thenReturn(true);
        when(mockSegmentingHandler.isPrimaryVersionLeader()).thenReturn(true);
        stubVersionFilters(Collections.singleton("currentWorker"), Collections.singleton("noHashWorker"));
        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                Integer.MAX_VALUE);
        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics("currentWorker"));
        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics("noHashWorker"));
        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics("deployingWorker"));

        leaseAssignmentManagerRunnable.run();

        Mockito.verify(scope).addData(eq("NumWorkersOnPrimaryVersion"), eq(2.0), any(), any());
        Mockito.verify(scope, Mockito.never())
                .addData(eq("NumWorkersOnDeployingVersion"), Mockito.anyDouble(), any(), any());
        Mockito.verify(scope).addData(eq("NumOfLeaseReassignmentsPrimaryVersion"), Mockito.anyDouble(), any(), any());
        Mockito.verify(scope, Mockito.never())
                .addData(eq("NumOfLeaseReassignmentsDeployingVersion"), Mockito.anyDouble(), any(), any());
    }

    /**
     * The DeployingLeader's throughput target comes from its own workers: the throughput of the leases they hold over
     * their number. The current Leader's target is still all leases' throughput over all active workers.
     */
    @Test
    void loadInMemoryStorageView_targetAverageThroughput_isScopedToTheLeadersSegment() throws Exception {
        when(mockSegmentingHandler.isEnabled()).thenReturn(true);
        stubVersionFilters(Collections.singleton("newWorker"), Collections.emptySet());
        final LeaseAssignmentManager leaseAssignmentManager = createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                Duration.ofHours(1).toMillis(),
                System::nanoTime,
                Integer.MAX_VALUE);
        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics("newWorker"));
        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics("oldWorker"));
        final Lease old1 = createDummyLease("old1", "oldWorker");
        old1.throughputKBps(1000D);
        final Lease old2 = createDummyLease("old2", "oldWorker");
        old2.throughputKBps(1000D);
        final Lease new1 = createDummyLease("new1", "newWorker");
        new1.throughputKBps(100D);
        populateLeasesInLeaseTable(old1, old2, new1);

        when(mockSegmentingHandler.isPrimaryVersionLeader()).thenReturn(false);
        final LeaseAssignmentManager.InMemoryStorageView deployingView =
                leaseAssignmentManager.new InMemoryStorageView();
        deployingView.loadInMemoryStorageView(new NullMetricsScope());
        // Only newWorker's lease: 100 KB/s over 1 worker.
        assertEquals(100D, deployingView.getTargetAverageThroughput(), 0.001);

        when(mockSegmentingHandler.isPrimaryVersionLeader()).thenReturn(true);
        final LeaseAssignmentManager.InMemoryStorageView currentView = leaseAssignmentManager.new InMemoryStorageView();
        currentView.loadInMemoryStorageView(new NullMetricsScope());
        // All leases: 2100 KB/s over 2 workers.
        assertEquals(1050D, currentView.getTargetAverageThroughput(), 0.001);
    }

    /** Stubs the handler's version filters: which worker ids are on this leader's hash, and which have none. */
    private void stubVersionFilters(final Set<String> onMyHash, final Set<String> noOrStaleHash) {
        when(mockSegmentingHandler.filterWorkersOnVersionHash(any())).thenAnswer(inv -> {
            final List<WorkerMetricStats> workers = inv.getArgument(0);
            return workers.stream()
                    .filter(w -> onMyHash.contains(w.getWorkerId()))
                    .collect(Collectors.toList());
        });
        when(mockSegmentingHandler.filterWorkersWithNoOrStaleVersionHash(any())).thenAnswer(inv -> {
            final List<WorkerMetricStats> workers = inv.getArgument(0);
            return workers.stream()
                    .filter(w -> noOrStaleHash.contains(w.getWorkerId()))
                    .collect(Collectors.toList());
        });
    }

    @Test
    void performAssignment_segmentingDisabled_noRoleMetrics() throws Exception {
        final software.amazon.kinesis.metrics.MetricsScope scope = captureLamMetrics();
        when(mockSegmentingHandler.isEnabled()).thenReturn(false);
        when(mockSegmentingHandler.isPrimaryVersionLeader()).thenReturn(true);
        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                Integer.MAX_VALUE);
        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics(TEST_TAKE_WORKER_ID));

        leaseAssignmentManagerRunnable.run();

        Mockito.verify(scope, Mockito.never()).addData(eq("PrimaryLeaderRuns"), Mockito.anyDouble(), any(), any());
        Mockito.verify(scope, Mockito.never()).addData(eq("DeployingLeaderRuns"), Mockito.anyDouble(), any(), any());
        for (final String name : new String[] {
            "NumWorkersOnDeployingVersion",
            "NumWorkersOnPrimaryVersion",
            "NumOfLeaseReassignmentsDeployingVersion",
            "NumOfLeaseReassignmentsPrimaryVersion"
        }) {
            Mockito.verify(scope, Mockito.never()).addData(eq(name), Mockito.anyDouble(), any(), any());
        }
    }

    private software.amazon.kinesis.metrics.MetricsScope captureLamMetrics() {
        final software.amazon.kinesis.metrics.MetricsFactory factory =
                mock(software.amazon.kinesis.metrics.MetricsFactory.class);
        final software.amazon.kinesis.metrics.MetricsScope scope =
                mock(software.amazon.kinesis.metrics.MetricsScope.class);
        when(factory.createMetrics()).thenReturn(scope);
        lamMetricsFactory = factory;
        return scope;
    }

    @Test
    void performAssignment_primaryLeader_assignsToAllWorkers() throws Exception {
        when(mockSegmentingHandler.isPrimaryVersionLeader()).thenReturn(true);

        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                Integer.MAX_VALUE);

        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics(TEST_TAKE_WORKER_ID));
        final WorkerMetricStats otherWorker = createDummyTakeWorkerMetrics("otherWorker");
        otherWorker.setProperties(Collections.singletonMap("versionHash", "differentHash"));
        workerMetricsDAO.updateMetrics(otherWorker);

        leaseRefresher.createLeaseIfNotExists(createDummyUnAssignedLease("lease1"));
        leaseRefresher.createLeaseIfNotExists(createDummyUnAssignedLease("lease2"));

        leaseAssignmentManagerRunnable.run();

        assertTrue(
                leaseRefresher.listLeases().stream().anyMatch(lease -> TEST_TAKE_WORKER_ID.equals(lease.leaseOwner())));
        assertTrue(leaseRefresher.listLeases().stream().anyMatch(lease -> "otherWorker".equals(lease.leaseOwner())));
    }

    @Test
    void performAssignment_deployingLeader_varianceBalancingRespectsVersionFilter() throws Exception {
        when(mockSegmentingHandler.isPrimaryVersionLeader()).thenReturn(false);

        final WorkerMetricStats yieldWorker = createDummyYieldWorkerMetrics(TEST_YIELD_WORKER_ID);
        final WorkerMetricStats takeWorker = createDummyTakeWorkerMetrics(TEST_TAKE_WORKER_ID);
        // Old worker has lowest utilization — would receive leases if not filtered out
        final WorkerMetricStats oldWorker = createDummyWorkerMetrics("oldWorker", 10D, 80L);
        oldWorker.setProperties(Collections.singletonMap("versionHash", "differentHash"));

        when(mockSegmentingHandler.filterWorkersOnVersionHash(any()))
                .thenReturn(Arrays.asList(yieldWorker, takeWorker));

        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 10),
                Duration.ofHours(1).toMillis(),
                System::nanoTime,
                Integer.MAX_VALUE);

        workerMetricsDAO.updateMetrics(yieldWorker);
        workerMetricsDAO.updateMetrics(takeWorker);
        workerMetricsDAO.updateMetrics(oldWorker);

        final Lease lease1 = createDummyLease("lease1", TEST_YIELD_WORKER_ID);
        lease1.throughputKBps(1000D);
        final Lease lease2 = createDummyLease("lease2", TEST_YIELD_WORKER_ID);
        populateLeasesInLeaseTable(lease1, lease2);

        leaseAssignmentManagerRunnable.run();

        assertEquals(
                0L,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> "oldWorker".equals(lease.leaseOwner()))
                        .count());
        assertEquals(
                1,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> TEST_TAKE_WORKER_ID.equals(lease.leaseOwner()))
                        .count());
    }

    @Test
    void performAssignment_deployingLeader_doesNotAssignUnassignedLeasesEvenWhenAllWorkersOnSameVersion()
            throws Exception {
        when(mockSegmentingHandler.isPrimaryVersionLeader()).thenReturn(false);

        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                Integer.MAX_VALUE);

        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics("worker1"));
        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics("worker2"));

        leaseRefresher.createLeaseIfNotExists(createDummyUnAssignedLease("lease1"));
        leaseRefresher.createLeaseIfNotExists(createDummyUnAssignedLease("lease2"));

        leaseAssignmentManagerRunnable.run();

        assertFalse(leaseRefresher.listLeases().stream().anyMatch(lease -> "worker1".equals(lease.leaseOwner())));
        assertFalse(leaseRefresher.listLeases().stream().anyMatch(lease -> "worker2".equals(lease.leaseOwner())));
    }

    /**
     * F6: a DeployingLeader whose segment is the whole active fleet (e.g. at the end of a rollforward) skips the run
     * instead of balancing the same workers as the current Leader.
     */
    @Test
    void performAssignment_deployingLeader_skipsRunWhenAllActiveWorkersOnItsVersion() throws Exception {
        when(mockSegmentingHandler.isEnabled()).thenReturn(true);
        when(mockSegmentingHandler.isPrimaryVersionLeader()).thenReturn(false);
        when(mockSegmentingHandler.isAllActiveWorkersOnThisVersion()).thenReturn(true);

        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                Integer.MAX_VALUE);
        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics("worker1"));
        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics("worker2"));
        leaseRefresher.createLeaseIfNotExists(createDummyLease("lease1", "worker1"));
        leaseRefresher.createLeaseIfNotExists(createDummyLease("lease2", "worker1"));
        leaseRefresher.createLeaseIfNotExists(createDummyLease("lease3", "worker1"));
        leaseRefresher.createLeaseIfNotExists(createDummyLease("lease4", "worker1"));

        leaseAssignmentManagerRunnable.run();

        // Nothing moved, although worker1 holds every lease.
        assertEquals(
                4L,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> "worker1".equals(lease.leaseOwner()))
                        .count());
        Mockito.verify(mockSegmentingHandler).setAllActiveWorkersOnThisVersion(any(), any());
    }

    @Test
    void performAssignment_deployingLeader_staleWorkerExcludedFromVarianceBalancing() throws Exception {
        when(mockSegmentingHandler.isPrimaryVersionLeader()).thenReturn(false);
        when(mockSegmentingHandler.isWorkerVersionHashStale(any())).thenReturn(true);

        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 10),
                Duration.ofHours(1).toMillis(),
                System::nanoTime,
                Integer.MAX_VALUE);

        workerMetricsDAO.updateMetrics(createDummyYieldWorkerMetrics(TEST_YIELD_WORKER_ID));
        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics(TEST_TAKE_WORKER_ID));

        final Lease lease1 = createDummyLease("lease1", TEST_YIELD_WORKER_ID);
        lease1.throughputKBps(1000D);
        populateLeasesInLeaseTable(lease1);

        leaseAssignmentManagerRunnable.run();

        // Stale workers should not receive rebalanced leases
        assertEquals(
                0L,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> TEST_TAKE_WORKER_ID.equals(lease.leaseOwner()))
                        .count());
    }

    @Test
    void performAssignment_noDeployingLeader_varianceBalancingUsesAllActiveWorkers() throws Exception {
        when(mockSegmentingHandler.isPrimaryVersionLeader()).thenReturn(true);

        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 10),
                Duration.ofHours(1).toMillis(),
                System::nanoTime,
                Integer.MAX_VALUE);

        workerMetricsDAO.updateMetrics(createDummyYieldWorkerMetrics(TEST_YIELD_WORKER_ID));
        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics(TEST_TAKE_WORKER_ID));
        // Worker with different version hash should still participate in balancing
        final WorkerMetricStats otherWorker = createDummyTakeWorkerMetrics("otherWorker");
        otherWorker.setProperties(Collections.singletonMap("versionHash", "differentHash"));
        workerMetricsDAO.updateMetrics(otherWorker);

        final Lease lease1 = createDummyLease("lease1", TEST_YIELD_WORKER_ID);
        lease1.throughputKBps(1000D);
        final Lease lease2 = createDummyLease("lease2", TEST_YIELD_WORKER_ID);
        populateLeasesInLeaseTable(lease1, lease2);

        leaseAssignmentManagerRunnable.run();

        // With no deploying leader, all active workers participate in variance balancing
        final long totalRebalanced = leaseRefresher.listLeases().stream()
                .filter(lease ->
                        TEST_TAKE_WORKER_ID.equals(lease.leaseOwner()) || "otherWorker".equals(lease.leaseOwner()))
                .count();
        assertTrue(totalRebalanced > 0, "Expected rebalancing to include workers regardless of version hash");
    }

    @Test
    void performAssignment_withDeployingLeader_varianceBalancingUsesOnlyVersionFilteredWorkers() throws Exception {
        when(mockSegmentingHandler.isPrimaryVersionLeader()).thenReturn(false);

        final WorkerMetricStats yieldWorker = createDummyYieldWorkerMetrics(TEST_YIELD_WORKER_ID);
        final WorkerMetricStats takeWorker = createDummyTakeWorkerMetrics(TEST_TAKE_WORKER_ID);
        // otherWorker has lowest utilization — would receive leases if not filtered out
        final WorkerMetricStats otherWorker = createDummyWorkerMetrics("otherWorker", 10D, 80L);
        otherWorker.setProperties(Collections.singletonMap("versionHash", "differentHash"));

        when(mockSegmentingHandler.filterWorkersOnVersionHash(any()))
                .thenReturn(Arrays.asList(yieldWorker, takeWorker));

        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 10),
                Duration.ofHours(1).toMillis(),
                System::nanoTime,
                Integer.MAX_VALUE);

        workerMetricsDAO.updateMetrics(yieldWorker);
        workerMetricsDAO.updateMetrics(takeWorker);
        workerMetricsDAO.updateMetrics(otherWorker);

        final Lease lease1 = createDummyLease("lease1", TEST_YIELD_WORKER_ID);
        lease1.throughputKBps(1000D);
        final Lease lease2 = createDummyLease("lease2", TEST_YIELD_WORKER_ID);
        populateLeasesInLeaseTable(lease1, lease2);

        leaseAssignmentManagerRunnable.run();

        // With deploying leader, only version-filtered workers participate
        assertEquals(
                0L,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> "otherWorker".equals(lease.leaseOwner()))
                        .count());
        assertEquals(
                1,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> TEST_TAKE_WORKER_ID.equals(lease.leaseOwner()))
                        .count());
    }

    @Test
    void performAssignment_disabled_assignsToAllWorkersRegardlessOfVersion() throws Exception {
        when(mockSegmentingHandler.isEnabled()).thenReturn(false);
        when(mockSegmentingHandler.isPrimaryVersionLeader()).thenReturn(true);

        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                Integer.MAX_VALUE);

        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics(TEST_TAKE_WORKER_ID));
        final WorkerMetricStats otherWorker = createDummyTakeWorkerMetrics("otherWorker");
        otherWorker.setProperties(Collections.singletonMap("versionHash", "differentHash"));
        workerMetricsDAO.updateMetrics(otherWorker);

        leaseRefresher.createLeaseIfNotExists(createDummyUnAssignedLease("lease1"));
        leaseRefresher.createLeaseIfNotExists(createDummyUnAssignedLease("lease2"));

        leaseAssignmentManagerRunnable.run();

        // When disabled, all workers get leases regardless of version
        assertTrue(
                leaseRefresher.listLeases().stream().anyMatch(lease -> TEST_TAKE_WORKER_ID.equals(lease.leaseOwner())));
        assertTrue(leaseRefresher.listLeases().stream().anyMatch(lease -> "otherWorker".equals(lease.leaseOwner())));
    }

    // =====================================================================================================
    // Freeing slots held by SHARD_END and blocked leases, ready-first assignment, and queueing SHARD_END leases
    // for deletion. In these tests, "ready" means every parent lease is at SHARD_END or gone, and "blocked" means a
    // parent lease still exists and isn't at SHARD_END.
    // =====================================================================================================

    private static final String WORKER_A = "workerA";
    private static final String WORKER_B = "workerB";

    /**
     * A worker at maxLeasesForWorker whose only lease is at SHARD_END: the leader evicts it before assigning, so its
     * ready child gets the freed slot in the same run, and the SHARD_END lease isn't assigned again.
     */
    @ParameterizedTest
    @EnumSource(LeaseAssignmentStrategy.class)
    void performAssignment_ownedShardEndLease_evictedAndItsSlotAssignedInSameRun(final LeaseAssignmentStrategy strategy)
            throws Exception {
        createLeaseAssignmentManagerWithStrategy(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20), 100L, System::nanoTime, 1, strategy);
        workerMetricsDAO.updateMetrics(createDummyDefaultWorkerMetrics(WORKER_A));
        populateLeasesInLeaseTable(shardEndLease("parent", WORKER_A, "child"), childLease("child", null, "parent"));

        leaseAssignmentManagerRunnable.run();

        assertNull(leaseRefresher.getLease("parent").leaseOwner());
        assertEquals(WORKER_A, leaseRefresher.getLease("child").leaseOwner());
    }

    /** An unowned SHARD_END lease is never assigned, even to a worker with free slots. */
    @Test
    void performAssignment_unownedShardEndLease_notAssigned() throws Exception {
        createLeaseAssignmentManagerWithStrategy(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                5,
                LeaseAssignmentStrategy.LEASE_COUNT_BASED);
        workerMetricsDAO.updateMetrics(createDummyDefaultWorkerMetrics(WORKER_A));
        populateLeasesInLeaseTable(shardEndLease("parent", null, "child"), childLease("child", WORKER_A, "parent"));

        leaseAssignmentManagerRunnable.run();

        assertNull(leaseRefresher.getLease("parent").leaseOwner());
    }

    /**
     * An eviction call that throws (here, throttling), below the per-run failure limit: the run goes on, but the
     * SHARD_END lease keeps its owner and its slot, so nothing is assigned into the slot it would have freed. The
     * lease being queued for deletion is what shows the run went on: queueing is the last step of a run, after the
     * assignments, so it only happens if the failed eviction didn't end the run. Relies on
     * {@link ShardEndLeaseEvictionHelper#MAX_FAILED_LEASE_EVICTIONS_PER_RUN} being more than 1, so one failed eviction
     * doesn't fail the run.
     */
    @ParameterizedTest
    @EnumSource(LeaseAssignmentStrategy.class)
    void performAssignment_evictionThrows_slotStaysCountedAndRunContinues(final LeaseAssignmentStrategy strategy)
            throws Exception {
        final LeaseRefresher throttledRefresher = Mockito.spy(leaseRefresher);
        Mockito.doThrow(new ProvisionedThroughputException("throttled", null))
                .when(throttledRefresher)
                .evictLease(any(Lease.class));
        createLeaseAssignmentManagerWithStrategy(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                1,
                throttledRefresher,
                entityDAO,
                workerMetricsDAO,
                strategy);
        workerMetricsDAO.updateMetrics(createDummyDefaultWorkerMetrics(WORKER_A));
        populateLeasesInLeaseTable(shardEndLease("parent", WORKER_A, "child"), childLease("child", null, "parent"));

        leaseAssignmentManagerRunnable.run();

        assertEquals(WORKER_A, leaseRefresher.getLease("parent").leaseOwner());
        assertNull(leaseRefresher.getLease("child").leaseOwner());
        // Queueing for deletion is the last step of a run, so it happening shows the run went on.
        verify(mockLeaseCleanupManager).enqueueForDeletion(any());
    }

    /**
     * MAX_FAILED_LEASE_EVICTIONS_PER_RUN eviction calls throw: the run fails before assigning anything (even a lease
     * the worker has room for) or queueing anything.
     */
    @ParameterizedTest
    @EnumSource(LeaseAssignmentStrategy.class)
    void performAssignment_tooManyEvictionsThrow_runFailsBeforeAssigning(final LeaseAssignmentStrategy strategy)
            throws Exception {
        final LeaseRefresher throttledRefresher = Mockito.spy(leaseRefresher);
        Mockito.doThrow(new ProvisionedThroughputException("throttled", null))
                .when(throttledRefresher)
                .evictLease(any(Lease.class));
        final int shardEndLeases = ShardEndLeaseEvictionHelper.MAX_FAILED_LEASE_EVICTIONS_PER_RUN;
        createLeaseAssignmentManagerWithStrategy(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                shardEndLeases + 5,
                throttledRefresher,
                entityDAO,
                workerMetricsDAO,
                strategy);
        workerMetricsDAO.updateMetrics(createDummyDefaultWorkerMetrics(WORKER_A));
        for (int i = 0; i < shardEndLeases; i++) {
            populateLeasesInLeaseTable(shardEndLease("done" + i, WORKER_A, "next" + i));
        }
        populateLeasesInLeaseTable(childLease("ready", null));

        leaseAssignmentManagerRunnable.run();

        assertNull(leaseRefresher.getLease("ready").leaseOwner());
        verify(mockLeaseCleanupManager, never()).enqueueForDeletion(any());
    }

    /**
     * An eviction whose condition fails (the lease changed hands since the scan) isn't an error, but the slot stays
     * counted, so the worker at maxLeasesForWorker gets nothing new. A failed condition counts toward the per-run
     * failure limit; this test relies on {@link ShardEndLeaseEvictionHelper#MAX_FAILED_LEASE_EVICTIONS_PER_RUN} being
     * more than 1, so one failure doesn't fail the run.
     */
    @ParameterizedTest
    @EnumSource(LeaseAssignmentStrategy.class)
    void performAssignment_evictionConditionFails_slotStaysCounted(final LeaseAssignmentStrategy strategy)
            throws Exception {
        final LeaseRefresher refresher = Mockito.spy(leaseRefresher);
        Mockito.doReturn(false).when(refresher).evictLease(any(Lease.class));
        createLeaseAssignmentManagerWithStrategy(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                1,
                refresher,
                entityDAO,
                workerMetricsDAO,
                strategy);
        workerMetricsDAO.updateMetrics(createDummyDefaultWorkerMetrics(WORKER_A));
        populateLeasesInLeaseTable(shardEndLease("parent", WORKER_A, "child"), childLease("child", null, "parent"));

        leaseAssignmentManagerRunnable.run();

        assertEquals(WORKER_A, leaseRefresher.getLease("parent").leaseOwner());
        assertNull(leaseRefresher.getLease("child").leaseOwner());
    }

    /**
     * One free slot, a ready lease, and a merge child still waiting on its other parent: the ready lease gets the
     * slot. (Capacity isn't short, so nothing is evicted.)
     */
    @ParameterizedTest
    @EnumSource(LeaseAssignmentStrategy.class)
    void performAssignment_readyLeaseAssignedBeforeBlockedLease(final LeaseAssignmentStrategy strategy)
            throws Exception {
        createLeaseAssignmentManagerWithStrategy(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20), 100L, System::nanoTime, 1, strategy);
        workerMetricsDAO.updateMetrics(createDummyDefaultWorkerMetrics(WORKER_A));
        workerMetricsDAO.updateMetrics(createDummyDefaultWorkerMetrics(WORKER_B));
        populateLeasesInLeaseTable(
                shardEndLease("finishedParent", null, "mergeChild"),
                childLease("runningParent", WORKER_B),
                childLease("mergeChild", null, "finishedParent", "runningParent"),
                childLease("ready", null));

        leaseAssignmentManagerRunnable.run();

        assertEquals(WORKER_A, leaseRefresher.getLease("ready").leaseOwner());
        assertNull(leaseRefresher.getLease("mergeChild").leaseOwner());
        assertEquals(WORKER_B, leaseRefresher.getLease("runningParent").leaseOwner());
    }

    /**
     * A blocked lease (still waiting on a parent) keeps its slot even when a ready lease needs one and none are free:
     * only SHARD_END leases are evicted. The ready lease gets a slot once one frees up.
     */
    @Test
    void performAssignment_noFreeSlotForReadyLease_blockedLeaseKeepsItsSlot() throws Exception {
        createLeaseAssignmentManagerWithStrategy(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                1,
                LeaseAssignmentStrategy.LEASE_COUNT_BASED);
        workerMetricsDAO.updateMetrics(createDummyDefaultWorkerMetrics(WORKER_A));
        populateLeasesInLeaseTable(
                childLease("blocked", WORKER_A, "done", "unownedParent"),
                shardEndLease("done", null, "blocked"),
                childLease("unownedParent", null));

        leaseAssignmentManagerRunnable.run();

        assertEquals(WORKER_A, leaseRefresher.getLease("blocked").leaseOwner());
        assertNull(leaseRefresher.getLease("unownedParent").leaseOwner());
    }

    /**
     * Free slots cover the ready leases: no blocked lease is evicted, and a slot left after the ready leases goes to a
     * blocked lease. The leases are one split: an open parent, which is ready, and its two children, which are blocked
     * until the parent reaches SHARD_END. Worker A holds one child and has two free slots: the parent gets the first,
     * and the other child gets the spare.
     */
    @Test
    void performAssignment_freeSlotsCoverReadyLeases_keepsBlockedLeasesAndGivesThemSpareSlots() throws Exception {
        createLeaseAssignmentManagerWithStrategy(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                3,
                LeaseAssignmentStrategy.LEASE_COUNT_BASED);
        workerMetricsDAO.updateMetrics(createDummyDefaultWorkerMetrics(WORKER_A));
        populateLeasesInLeaseTable(
                childLease("parent", null),
                childLease("ownedChild", WORKER_A, "parent"),
                childLease("unownedChild", null, "parent"));
        final Long ownedChildLeaseCounter =
                leaseRefresher.getLease("ownedChild").leaseCounter();

        leaseAssignmentManagerRunnable.run();

        // ownedChild kept its slot: evicting or reassigning it would have incremented its leaseCounter, and with one
        // worker an eviction followed by a reassignment would end with the same owner.
        assertEquals(WORKER_A, leaseRefresher.getLease("ownedChild").leaseOwner());
        assertEquals(
                ownedChildLeaseCounter, leaseRefresher.getLease("ownedChild").leaseCounter());
        assertEquals(WORKER_A, leaseRefresher.getLease("parent").leaseOwner());
        assertEquals(WORKER_A, leaseRefresher.getLease("unownedChild").leaseOwner());
    }

    /**
     * Every SHARD_END lease is queued for deletion once per leadership term (not again on the next run), whether or
     * not it was owned.
     */
    @Test
    void performAssignment_shardEndLeases_queuedOnce() throws Exception {
        // 1. Worker A is the only worker, and can hold up to 5 leases.
        createLeaseAssignmentManagerWithStrategy(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                5,
                LeaseAssignmentStrategy.LEASE_COUNT_BASED);
        workerMetricsDAO.updateMetrics(createDummyDefaultWorkerMetrics(WORKER_A));

        // 2. Three generations: parent and child are both at SHARD_END (parent owned by A, child unowned), and
        //    grandchild is still processing on A, so it isn't queued.
        final Lease parent = shardEndLease("parent", WORKER_A, "child");
        final Lease child = childLease("child", null, "parent");
        child.checkpoint(ExtendedSequenceNumber.SHARD_END);
        child.childShardIds(Collections.singletonList("grandchild"));
        final Lease grandchild = childLease("grandchild", WORKER_A, "child");
        populateLeasesInLeaseTable(parent, child, grandchild);

        // 3. Run twice: the second run must not queue them again.
        leaseAssignmentManagerRunnable.run();
        leaseAssignmentManagerRunnable.run();

        // 4. Exactly two requests across both runs, one for each SHARD_END lease.
        final ArgumentCaptor<LeasePendingDeletion> queued = ArgumentCaptor.forClass(LeasePendingDeletion.class);
        verify(mockLeaseCleanupManager, Mockito.times(2)).enqueueForDeletion(queued.capture());
        final Map<String, LeasePendingDeletion> queuedByLeaseKey = queued.getAllValues().stream()
                .collect(Collectors.toMap(pending -> pending.lease().leaseKey(), pending -> pending));
        assertEquals(new HashSet<>(Arrays.asList("parent", "child")), queuedByLeaseKey.keySet());

        // 5. Each request is built for its own lease; the child's ShardInfo also carries its parent shard.
        assertDeletionRequestFor(queuedByLeaseKey.get("parent"), "parent", Collections.emptyList());
        assertDeletionRequestFor(queuedByLeaseKey.get("child"), "child", Collections.singletonList("parent"));
    }

    /**
     * The deletion request is for the given single-stream lease, built the way ShutdownTask builds one: the test's
     * stream, a ShardInfo for the lease with its parent shards, and the stream's ShardDetector.
     */
    private void assertDeletionRequestFor(
            final LeasePendingDeletion pending, final String leaseKey, final List<String> parentShardIds) {
        assertEquals(leaseKey, pending.lease().leaseKey());
        assertEquals(STREAM_CONFIG.streamIdentifier(), pending.streamIdentifier());
        assertEquals(leaseKey, pending.shardInfo().shardId());
        assertEquals(parentShardIds, pending.shardInfo().parentShardIds());
        assertEquals(mockShardDetector, pending.shardDetector());
    }

    /**
     * From run to run, the leader queues only the SHARD_END leases it hasn't queued yet, and forgets the ones that
     * have since been deleted from the lease table: a lease with a forgotten key that's at SHARD_END again is queued
     * again.
     */
    @Test
    void performAssignment_shardEndLeasesAcrossRuns_queuesOnlyNewOnesAndForgetsDeletedOnes() throws Exception {
        // 1. Worker A is the only worker, and can hold up to 5 leases.
        createLeaseAssignmentManagerWithStrategy(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                5,
                LeaseAssignmentStrategy.LEASE_COUNT_BASED);
        workerMetricsDAO.updateMetrics(createDummyDefaultWorkerMetrics(WORKER_A));

        // 2. Run 1: leases A and B are at SHARD_END, so both are queued.
        populateLeasesInLeaseTable(shardEndLease("leaseA", null), shardEndLease("leaseB", null));
        assertEquals(new HashSet<>(Arrays.asList("leaseA", "leaseB")), queuedLeaseKeysInRun());

        // 3. Run 2: A was deleted (as a LeaseCleanupManager would), B is still waiting, and C has reached SHARD_END,
        //    so only C is queued.
        leaseRefresher.deleteLease(leaseRefresher.getLease("leaseA"));
        populateLeasesInLeaseTable(shardEndLease("leaseC", null));
        assertEquals(Collections.singleton("leaseC"), queuedLeaseKeysInRun());

        // 4. Run 3: a lease with A's key is at SHARD_END again. A was forgotten in run 2, so it's queued again; B and C
        //    aren't.
        populateLeasesInLeaseTable(shardEndLease("leaseA", null));
        assertEquals(Collections.singleton("leaseA"), queuedLeaseKeysInRun());
    }

    /**
     * Runs the leader once, and returns the keys of the leases it queued for deletion in that run. Leases are queued
     * in no particular order within a run, so it's a set.
     */
    private Set<String> queuedLeaseKeysInRun() {
        clearInvocations(mockLeaseCleanupManager);
        leaseAssignmentManagerRunnable.run();
        final ArgumentCaptor<LeasePendingDeletion> queued = ArgumentCaptor.forClass(LeasePendingDeletion.class);
        verify(mockLeaseCleanupManager, atLeast(0)).enqueueForDeletion(queued.capture());
        return queued.getAllValues().stream()
                .map(pending -> pending.lease().leaseKey())
                .collect(Collectors.toSet());
    }

    /** With cleanupLeasesUponShardCompletion off, nothing is queued, but SHARD_END leases are still evicted. */
    @Test
    void performAssignment_cleanupDisabled_evictsButDoesNotQueue() throws Exception {
        cleanupLeasesUponShardCompletion = false;
        createLeaseAssignmentManagerWithStrategy(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                5,
                LeaseAssignmentStrategy.LEASE_COUNT_BASED);
        workerMetricsDAO.updateMetrics(createDummyDefaultWorkerMetrics(WORKER_A));
        populateLeasesInLeaseTable(shardEndLease("parent", WORKER_A, "child"), childLease("child", WORKER_A, "parent"));

        leaseAssignmentManagerRunnable.run();

        assertNull(leaseRefresher.getLease("parent").leaseOwner());
        verify(mockLeaseCleanupManager, never()).enqueueForDeletion(any());
    }

    /**
     * A SHARD_END lease whose stream this worker doesn't track isn't queued, and is queued on a later run once the
     * stream is tracked.
     */
    @Test
    void performAssignment_untrackedStream_queuedOnceItCanBe() throws Exception {
        createLeaseAssignmentManagerWithStrategy(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                5,
                LeaseAssignmentStrategy.LEASE_COUNT_BASED);
        workerMetricsDAO.updateMetrics(createDummyDefaultWorkerMetrics(WORKER_A));
        populateLeasesInLeaseTable(shardEndLease("parent", null, "child"), childLease("child", WORKER_A, "parent"));
        currentStreamConfigMap.clear();

        leaseAssignmentManagerRunnable.run();
        verify(mockLeaseCleanupManager, never()).enqueueForDeletion(any());

        currentStreamConfigMap.put(STREAM_CONFIG.streamIdentifier(), STREAM_CONFIG);
        leaseAssignmentManagerRunnable.run();
        verify(mockLeaseCleanupManager, Mockito.times(1)).enqueueForDeletion(any());
    }

    /** A lease at SHARD_END whose children have leases, owned by {@code owner} (null for unowned). */
    private Lease shardEndLease(final String leaseKey, final String owner, final String... childLeaseKeys) {
        final Lease lease = isNull(owner) ? createDummyUnAssignedLease(leaseKey) : createDummyLease(leaseKey, owner);
        lease.checkpoint(ExtendedSequenceNumber.SHARD_END);
        lease.childShardIds(Arrays.asList(childLeaseKeys));
        return lease;
    }

    /** A lease that isn't at SHARD_END, with the given parent leases, owned by {@code owner} (null for unowned). */
    private Lease childLease(final String leaseKey, final String owner, final String... parentLeaseKeys) {
        final Lease lease = isNull(owner) ? createDummyUnAssignedLease(leaseKey) : createDummyLease(leaseKey, owner);
        lease.parentShardIds(Arrays.asList(parentLeaseKeys));
        return lease;
    }

    private LeaseAssignmentManager createLeaseAssignmentManager(
            final LeaseManagementConfig.WorkerUtilizationAwareAssignmentConfig config,
            final Long leaseDurationMillis,
            final Supplier<Long> nanoTimeProvider,
            final int maxLeasesForWorker) {

        return createLeaseAssignmentManager(
                config, leaseDurationMillis, nanoTimeProvider, maxLeasesForWorker, leaseRefresher, workerMetricsDAO);
    }

    private LeaseAssignmentManager createLeaseAssignmentManager(
            final LeaseManagementConfig.WorkerUtilizationAwareAssignmentConfig config,
            final Long leaseDurationMillis,
            final Supplier<Long> nanoTimeProvider,
            final int maxLeasesForWorker,
            LeaseRefresher leaseRefresher,
            WorkerMetricStatsDAO workerMetricStatsDao) {

        return createLeaseAssignmentManagerWithStrategy(
                config,
                leaseDurationMillis,
                nanoTimeProvider,
                maxLeasesForWorker,
                leaseRefresher,
                entityDAO,
                workerMetricStatsDao,
                LeaseAssignmentStrategy.WORKER_UTILIZATION_AWARE);
    }

    private LeaseAssignmentManager createLeaseAssignmentManagerWithStrategy(
            final LeaseManagementConfig.WorkerUtilizationAwareAssignmentConfig config,
            final Long leaseDurationMillis,
            final Supplier<Long> nanoTimeProvider,
            final int maxLeasesForWorker,
            final LeaseAssignmentStrategy strategy) {

        return createLeaseAssignmentManagerWithStrategy(
                config,
                leaseDurationMillis,
                nanoTimeProvider,
                maxLeasesForWorker,
                leaseRefresher,
                entityDAO,
                workerMetricsDAO,
                strategy);
    }

    private LeaseAssignmentManager createLeaseAssignmentManagerWithStrategy(
            final LeaseManagementConfig.WorkerUtilizationAwareAssignmentConfig config,
            final Long leaseDurationMillis,
            final Supplier<Long> nanoTimeProvider,
            final int maxLeasesForWorker,
            LeaseRefresher leaseRefresher,
            EntityDAO entityDAO,
            WorkerMetricStatsDAO workerMetricStatsDao,
            final LeaseAssignmentStrategy strategy) {

        final LAMDataManager lamDataManager = new MigrationAwareLAMDataManager(
                entityDAO,
                workerMetricStatsDao,
                mockProvider,
                mock(Consumer.class),
                config,
                MoreExecutors.newDirectExecutorService(),
                new NullMetricsFactory());

        final LeaseAssignmentManager leaseAssignmentManager = new LeaseAssignmentManager(
                leaseRefresher,
                mockLeaderDecider,
                config,
                TEST_LEADER_WORKER_ID,
                leaseDurationMillis,
                lamMetricsFactory,
                scheduledExecutorService,
                nanoTimeProvider,
                maxLeasesForWorker,
                gracefulLeaseHandoffConfig,
                strategy,
                2 * leaseDurationMillis,
                streamIdCacheManager,
                lamDataManager,
                mockSegmentingHandler,
                new ShardEndLeaseDeletionHelper(
                        mockLeaseCleanupManager,
                        cleanupLeasesUponShardCompletion,
                        currentStreamConfigMap,
                        streamConfig -> streamConfig == STREAM_CONFIG ? mockShardDetector : null));
        leaseAssignmentManager.start();
        return leaseAssignmentManager;
    }

    @NotNull
    private static LeaseManagementConfig.WorkerUtilizationAwareAssignmentConfig
            getWorkerUtilizationAwareAssignmentConfig(final double maxThroughput, final int reBalanceThreshold) {
        final LeaseManagementConfig.WorkerUtilizationAwareAssignmentConfig config =
                new LeaseManagementConfig.WorkerUtilizationAwareAssignmentConfig();
        config.maxThroughputPerHostKBps(maxThroughput);
        config.workerMetricsReporterFreqInMillis(Duration.ofHours(1).toMillis());
        config.reBalanceThresholdPercentage(reBalanceThreshold);
        config.dampeningPercentage(80);
        config.staleWorkerMetricsEntryCleanupDuration(Duration.ofDays(1000));
        config.varianceBalancingFrequency(1);
        return config;
    }

    private Lease createDummyUnAssignedLease(final String leaseKey) {
        final Lease lease = new Lease();
        lease.leaseKey(leaseKey);
        lease.checkpoint(TRIM_HORIZON);
        return lease;
    }

    private Lease createDummyLease(final String leaseKey, final String leaseOwner) {
        final Lease lease = createDummyUnAssignedLease(leaseKey);
        lease.leaseOwner(leaseOwner);
        lease.leaseCounter(123L);
        lease.throughputKBps(10D);
        return lease;
    }

    private LeaseTableWorkerMetricStats createDummyDefaultWorkerMetrics(final String workerId) {
        final long currentTime = Instant.now().getEpochSecond();
        return WorkerMetricStats.LeaseTableWorkerMetricStats.builder()
                .workerId(workerId)
                .lastUpdateTime(currentTime)
                .metricStats(ImmutableMap.of())
                .properties(TEST_VERSION_HASH)
                .build();
    }

    private LeaseTableWorkerMetricStats createDummyYieldWorkerMetrics(final String workerId) {
        final long currentTime = Instant.now().getEpochSecond();
        return WorkerMetricStats.LeaseTableWorkerMetricStats.builder()
                .workerId(workerId)
                .lastUpdateTime(currentTime)
                .metricStats(ImmutableMap.of("C", ImmutableList.of(90D, 90D)))
                .operatingRange(ImmutableMap.of("C", ImmutableList.of(80L)))
                .properties(TEST_VERSION_HASH)
                .build();
    }

    private LeaseTableWorkerMetricStats createDummyTakeWorkerMetrics(final String workerId) {
        final long currentTime = Instant.now().getEpochSecond();
        return WorkerMetricStats.LeaseTableWorkerMetricStats.builder()
                .workerId(workerId)
                .lastUpdateTime(currentTime)
                .metricStats(ImmutableMap.of("C", ImmutableList.of(50D, 50D)))
                .operatingRange(ImmutableMap.of("C", ImmutableList.of(80L)))
                .properties(TEST_VERSION_HASH)
                .build();
    }

    private LeaseTableWorkerMetricStats createDummyWorkerMetrics(
            final String workerId, final double value, final long operatingRangeMax) {
        final long currentTime = Instant.now().getEpochSecond();
        return WorkerMetricStats.LeaseTableWorkerMetricStats.builder()
                .workerId(workerId)
                .lastUpdateTime(currentTime)
                .metricStats(ImmutableMap.of("C", ImmutableList.of(value, value)))
                .operatingRange(ImmutableMap.of("C", ImmutableList.of(operatingRangeMax)))
                .properties(TEST_VERSION_HASH)
                .build();
    }

    private LeaseTableWorkerMetricStats createWorkerWithFailingWorkerMetric(final String workerId) {
        final long currentTime = Instant.now().getEpochSecond();
        return WorkerMetricStats.LeaseTableWorkerMetricStats.builder()
                .workerId(workerId)
                .lastUpdateTime(currentTime)
                .metricStats(ImmutableMap.of("C", ImmutableList.of(50D, -1D)))
                .operatingRange(ImmutableMap.of("C", ImmutableList.of(80L)))
                .properties(TEST_VERSION_HASH)
                .build();
    }

    private LeaseTableWorkerMetricStats createWorkerWithFailingWorkerMetricInPast(final String workerId) {
        final long currentTime = Instant.now().getEpochSecond();
        return WorkerMetricStats.LeaseTableWorkerMetricStats.builder()
                .workerId(workerId)
                .lastUpdateTime(currentTime)
                .metricStats(ImmutableMap.of("C", ImmutableList.of(-1D, 50D, 50D)))
                .operatingRange(ImmutableMap.of("C", ImmutableList.of(80L)))
                .properties(TEST_VERSION_HASH)
                .build();
    }

    private LeaseTableWorkerMetricStats createWorkerWithHotWorkerMetricStats(final String workerId) {
        final long currentTime = Instant.now().getEpochSecond();
        return WorkerMetricStats.LeaseTableWorkerMetricStats.builder()
                .workerId(workerId)
                .lastUpdateTime(currentTime)
                .metricStats(ImmutableMap.of("C", ImmutableList.of(90D, 90D)))
                .operatingRange(ImmutableMap.of("C", ImmutableList.of(50L)))
                .properties(TEST_VERSION_HASH)
                .build();
    }

    private LeaseTableWorkerMetricStats createInActiveWorkerWithNoUtilization(final String workerId) {
        // Setting 0 as update time means worker is always expired.
        return WorkerMetricStats.LeaseTableWorkerMetricStats.builder()
                .workerId(workerId)
                .lastUpdateTime(0L)
                .metricStats(ImmutableMap.of("C", ImmutableList.of(5D, 5D)))
                .operatingRange(ImmutableMap.of("C", ImmutableList.of(80L)))
                .properties(TEST_VERSION_HASH)
                .build();
    }

    private void writeToWorkerMetricsTables(final LeaseTableWorkerMetricStats workerMetrics) {
        dynamoDbAsyncClient
                .putItem(PutItemRequest.builder()
                        .tableName(LEASE_TABLE_NAME)
                        .item(TableSchema.fromBean(LeaseTableWorkerMetricStats.class)
                                .itemToMap(workerMetrics, false))
                        .build())
                .join();
    }

    @Test
    void performAssignment_withWorkerUtilizationStrategy_usesVarianceDecider() throws Exception {
        // Variance decider assigns based on utilization, not lease count.
        // Yield worker (90% CPU) has 0 leases, Take worker (50% CPU) has 1 lease.
        // Variance decider should assign to Take worker (lower utilization) despite having more leases.
        // If lease-count decider were used instead, it would assign to Yield worker (fewer leases).
        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                Integer.MAX_VALUE);

        workerMetricsDAO.updateMetrics(createDummyYieldWorkerMetrics(TEST_YIELD_WORKER_ID));
        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics(TEST_TAKE_WORKER_ID));
        leaseRefresher.createLeaseIfNotExists(createDummyLease("existingLease", TEST_TAKE_WORKER_ID));
        leaseRefresher.createLeaseIfNotExists(createDummyUnAssignedLease("newLease"));

        leaseAssignmentManagerRunnable.run();

        final Map<String, String> leaseAssignments =
                leaseRefresher.listLeases().stream().collect(Collectors.toMap(Lease::leaseKey, Lease::leaseOwner));
        // Variance decider picks Take worker (lower CPU) even though it already has a lease
        assertEquals(TEST_TAKE_WORKER_ID, leaseAssignments.get("newLease"));
    }

    @Test
    void performAssignment_withLeaseCountStrategy_usesLeaseCountDecider() throws Exception {
        // Lease-count decider assigns based on lease count, ignoring utilization.
        // Yield worker (90% CPU) has 0 leases, Take worker (50% CPU) has 1 lease.
        // Lease-count decider should assign to Yield worker (fewer leases) despite higher utilization.
        // If variance decider were used instead, it would assign to Take worker (lower utilization).
        createLeaseAssignmentManagerWithStrategy(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                Integer.MAX_VALUE,
                LeaseAssignmentStrategy.LEASE_COUNT_BASED);

        workerMetricsDAO.updateMetrics(createDummyYieldWorkerMetrics(TEST_YIELD_WORKER_ID));
        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics(TEST_TAKE_WORKER_ID));
        leaseRefresher.createLeaseIfNotExists(createDummyLease("existingLease", TEST_TAKE_WORKER_ID));
        leaseRefresher.createLeaseIfNotExists(createDummyUnAssignedLease("newLease"));

        leaseAssignmentManagerRunnable.run();

        final Map<String, String> leaseAssignments =
                leaseRefresher.listLeases().stream().collect(Collectors.toMap(Lease::leaseKey, Lease::leaseOwner));
        // Lease-count decider picks Yield worker (fewer leases) despite higher CPU
        assertEquals(TEST_YIELD_WORKER_ID, leaseAssignments.get("newLease"));
    }

    // --- Migration: LAM balances to 3.4 workers (legacy-only metrics without entityType) ---

    @Test
    void performAssignment_duringMigration_assignsLeasesToBoth34And35Workers() throws Exception {
        // Create legacy worker metrics table (PK: wid) — simulates a pre-existing 3.4 deployment
        dynamoDbAsyncClient
                .createTable(b -> b.tableName(WORKER_METRICS_TABLE_NAME)
                        .keySchema(KeySchemaElement.builder()
                                .attributeName("wid")
                                .keyType(KeyType.HASH)
                                .build())
                        .attributeDefinitions(AttributeDefinition.builder()
                                .attributeName("wid")
                                .attributeType(ScalarAttributeType.S)
                                .build())
                        .provisionedThroughput(ProvisionedThroughput.builder()
                                .readCapacityUnits(5L)
                                .writeCapacityUnits(5L)
                                .build()))
                .join();

        // Simulate DEPLOYED state: 3.5 workers write to lease table, 3.4 workers write to legacy table
        final TableMigrationStatusProvider deployedProvider = mock(TableMigrationStatusProvider.class);
        when(deployedProvider.getTableMigrationStatus())
                .thenReturn(TableMigrationStatus.TABLE_MIGRATION_STATUS_DEPLOYED);
        when(deployedProvider.dynamicModeChangeSupportNeeded()).thenReturn(true);
        final WorkerMetricsTableConfig config = new WorkerMetricsTableConfig("applicationName");
        config.tableName(WORKER_METRICS_TABLE_NAME);
        WorkerMetricStatsDAO migrationDao =
                new WorkerMetricStatsDAO(dynamoDbAsyncClient, config, LEASE_TABLE_NAME, 10000L, deployedProvider);
        migrationDao.initialize();

        // 3.5 worker: writes metrics to lease table (has entityType)
        final String worker35 = "worker-3-5";
        migrationDao.updateMetrics(createDummyTakeWorkerMetrics(worker35));

        // 3.4 worker: writes metrics to legacy table WITHOUT entityType (simulates old KCL version)
        final String worker34 = "worker-3-4";
        final long currentTime = Instant.now().getEpochSecond();
        Map<String, AttributeValue> legacyItem = new HashMap<>();
        legacyItem.put("wid", AttributeValue.fromS(worker34));
        legacyItem.put("lut", AttributeValue.fromN(String.valueOf(currentTime)));
        legacyItem.put(
                "sts",
                AttributeValue.fromM(ImmutableMap.of(
                        "C",
                        AttributeValue.builder()
                                .l(AttributeValue.fromN("50.0"), AttributeValue.fromN("50.0"))
                                .build())));
        legacyItem.put(
                "opr",
                AttributeValue.fromM(ImmutableMap.of(
                        "C",
                        AttributeValue.builder().l(AttributeValue.fromN("80")).build())));
        legacyItem.put("p", AttributeValue.fromM(ImmutableMap.of("versionHash", AttributeValue.fromS("0"))));
        // Deliberately NO entityType attribute — simulates 3.4 worker
        dynamoDbAsyncClient
                .putItem(b -> b.tableName(WORKER_METRICS_TABLE_NAME).item(legacyItem))
                .join();

        // Create unassigned leases
        leaseRefresher.createLeaseIfNotExists(createDummyUnAssignedLease("lease1"));
        leaseRefresher.createLeaseIfNotExists(createDummyUnAssignedLease("lease2"));

        when(mockProvider.getTableMigrationStatus()).thenReturn(TableMigrationStatus.TABLE_MIGRATION_STATUS_DEPLOYED);
        createLeaseAssignmentManager(
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20),
                100L,
                System::nanoTime,
                Integer.MAX_VALUE,
                leaseRefresher,
                migrationDao);

        leaseAssignmentManagerRunnable.run();

        final Map<String, String> assignments =
                leaseRefresher.listLeases().stream().collect(Collectors.toMap(Lease::leaseKey, Lease::leaseOwner));

        // Both workers should have leases assigned — LAM must see 3.4 worker from legacy table
        assertTrue(assignments.containsValue(worker35), "3.5 worker should have leases assigned");
        assertTrue(
                assignments.containsValue(worker34), "3.4 worker (legacy, no entityType) should have leases assigned");
    }

    // ===== Absolute threshold tests =====

    @Test
    void performAssignment_absoluteThreshold_zeroThroughputLowCpu_noRebalance() throws Exception {
        // Two workers with zero-throughput (silent) shards at low CPU.
        // Fleet avg 0.3%. With absolute threshold of 10, rebalancing only triggers when a worker
        // is more than 5 percentage points from average. No worker exceeds that.
        final LeaseManagementConfig.WorkerUtilizationAwareAssignmentConfig config =
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 10);
        config.useAbsoluteReBalanceThreshold(true);
        createLeaseAssignmentManager(config, Duration.ofHours(1).toMillis(), System::nanoTime, Integer.MAX_VALUE);

        workerMetricsDAO.updateMetrics(createDummyWorkerMetrics("worker1", 0.5, 80));
        workerMetricsDAO.updateMetrics(createDummyWorkerMetrics("worker2", 0.1, 80));

        final Lease lease1 = createDummyLease("lease1", "worker1");
        lease1.throughputKBps(0D);
        final Lease lease2 = createDummyLease("lease2", "worker1");
        lease2.throughputKBps(0D);
        final Lease lease3 = createDummyLease("lease3", "worker1");
        lease3.throughputKBps(0D);
        final Lease lease4 = createDummyLease("lease4", "worker1");
        lease4.throughputKBps(0D);
        final Lease lease5 = createDummyLease("lease5", "worker1");
        lease5.throughputKBps(0D);
        final Lease lease6 = createDummyLease("lease6", "worker2");
        lease6.throughputKBps(0D);
        populateLeasesInLeaseTable(lease1, lease2, lease3, lease4, lease5, lease6);

        leaseAssignmentManagerRunnable.run();

        // With absolute threshold, all workers within ±5 points of avg → no rebalancing
        assertEquals(
                5,
                leaseRefresher.listLeases().stream()
                        .filter(l -> l.leaseOwner().equals("worker1"))
                        .count(),
                "Worker1 should keep all 5 leases — absolute threshold prevents triggering");
    }

    @Test
    void performAssignment_absoluteThreshold_nonZeroThroughputLowCpu_noRebalance() throws Exception {
        // Two workers at 12% and 8% CPU with non-zero throughput leases.
        // Fleet avg 10%. With absolute threshold of 10, rebalancing only triggers when a worker
        // is more than 5 percentage points from average. Neither worker exceeds that.
        final LeaseManagementConfig.WorkerUtilizationAwareAssignmentConfig config =
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 10);
        config.useAbsoluteReBalanceThreshold(true);
        createLeaseAssignmentManager(config, Duration.ofHours(1).toMillis(), System::nanoTime, Integer.MAX_VALUE);

        workerMetricsDAO.updateMetrics(createDummyWorkerMetrics("worker1", 12.0, 80));
        workerMetricsDAO.updateMetrics(createDummyWorkerMetrics("worker2", 8.0, 80));

        final Lease lease1 = createDummyLease("lease1", "worker1");
        lease1.throughputKBps(100D);
        final Lease lease2 = createDummyLease("lease2", "worker1");
        lease2.throughputKBps(200D);
        final Lease lease3 = createDummyLease("lease3", "worker1");
        lease3.throughputKBps(300D);
        final Lease lease4 = createDummyLease("lease4", "worker1");
        lease4.throughputKBps(400D);
        final Lease lease5 = createDummyLease("lease5", "worker2");
        lease5.throughputKBps(500D);
        populateLeasesInLeaseTable(lease1, lease2, lease3, lease4, lease5);

        leaseAssignmentManagerRunnable.run();

        // With absolute threshold, both workers within ±5 points of avg → no rebalancing
        assertEquals(
                4,
                leaseRefresher.listLeases().stream()
                        .filter(l -> l.leaseOwner().equals("worker1"))
                        .count(),
                "Worker1 should keep all 4 leases — absolute threshold prevents triggering");
    }

    @Test
    void performAssignment_absoluteThreshold_highCpu_rebalanceTriggered() throws Exception {
        // Yield worker at 90% CPU, take worker at 50% CPU. Fleet avg 70%.
        // With absolute threshold of 10, yield worker at 90% is more than 5 points above avg.
        // Rebalancing should trigger and leases should move.
        final LeaseManagementConfig.WorkerUtilizationAwareAssignmentConfig config =
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 10);
        config.useAbsoluteReBalanceThreshold(true);
        createLeaseAssignmentManager(config, Duration.ofHours(1).toMillis(), System::nanoTime, Integer.MAX_VALUE);

        workerMetricsDAO.updateMetrics(createDummyYieldWorkerMetrics(TEST_YIELD_WORKER_ID));
        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics(TEST_TAKE_WORKER_ID));

        final Lease lease1 = createDummyLease("lease1", TEST_YIELD_WORKER_ID);
        lease1.throughputKBps(100D);
        final Lease lease2 = createDummyLease("lease2", TEST_YIELD_WORKER_ID);
        lease2.throughputKBps(200D);
        final Lease lease3 = createDummyLease("lease3", TEST_YIELD_WORKER_ID);
        lease3.throughputKBps(300D);
        final Lease lease4 = createDummyLease("lease4", TEST_YIELD_WORKER_ID);
        lease4.throughputKBps(400D);
        populateLeasesInLeaseTable(lease1, lease2, lease3, lease4);

        leaseAssignmentManagerRunnable.run();

        // Yield worker at 90% is outside absolute threshold → rebalancing triggers
        assertTrue(
                leaseRefresher.listLeases().stream()
                                .filter(l -> l.leaseOwner().equals(TEST_TAKE_WORKER_ID))
                                .mapToDouble(Lease::throughputKBps)
                                .sum()
                        >= 100D,
                "Take worker should have received at least one lease from yield worker");
    }

    @Test
    void performAssignment_absoluteThreshold_withinBandButAboveOperatingRange_rebalanceTriggered() throws Exception {
        // Worker2 at 59% is within absolute band [40%, 60%] but above operating range (50).
        // Rebalancing should still trigger via operating range check.
        final LeaseManagementConfig.WorkerUtilizationAwareAssignmentConfig config =
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 20);
        config.useAbsoluteReBalanceThreshold(true);
        createLeaseAssignmentManager(config, 100L, System::nanoTime, Integer.MAX_VALUE);

        workerMetricsDAO.updateMetrics(createDummyWorkerMetrics("Worker1", 41, 50));
        workerMetricsDAO.updateMetrics(createDummyWorkerMetrics("Worker2", 59, 50));

        final Lease lease1 = createDummyLease("lease1", "Worker2");
        lease1.throughputKBps(1000);
        final Lease lease2 = createDummyLease("lease2", "Worker2");
        lease2.throughputKBps(1);
        populateLeasesInLeaseTable(lease1, lease2);

        leaseAssignmentManagerRunnable.run();

        assertEquals(
                1,
                leaseRefresher.listLeases().stream()
                        .filter(lease -> lease.leaseOwner().equals("Worker1"))
                        .count(),
                "Worker1 should receive a lease — Worker2 is above operating range despite being within absolute band");
    }

    @Test
    void performAssignment_absoluteThreshold_customThresholdValue_rebalanceTriggered() throws Exception {
        // Yield worker at 90%, take worker at 50%. Fleet avg 70%.
        // With a smaller absolute threshold (4), band is avg ±2 = [68%, 72%].
        // Yield worker at 90% is outside → triggers rebalancing.
        final LeaseManagementConfig.WorkerUtilizationAwareAssignmentConfig config =
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 4);
        config.useAbsoluteReBalanceThreshold(true);
        createLeaseAssignmentManager(config, Duration.ofHours(1).toMillis(), System::nanoTime, Integer.MAX_VALUE);

        workerMetricsDAO.updateMetrics(createDummyYieldWorkerMetrics(TEST_YIELD_WORKER_ID));
        workerMetricsDAO.updateMetrics(createDummyTakeWorkerMetrics(TEST_TAKE_WORKER_ID));

        final Lease lease1 = createDummyLease("lease1", TEST_YIELD_WORKER_ID);
        lease1.throughputKBps(100D);
        final Lease lease2 = createDummyLease("lease2", TEST_YIELD_WORKER_ID);
        lease2.throughputKBps(200D);
        final Lease lease3 = createDummyLease("lease3", TEST_YIELD_WORKER_ID);
        lease3.throughputKBps(300D);
        final Lease lease4 = createDummyLease("lease4", TEST_YIELD_WORKER_ID);
        lease4.throughputKBps(400D);
        populateLeasesInLeaseTable(lease1, lease2, lease3, lease4);

        leaseAssignmentManagerRunnable.run();

        assertTrue(
                leaseRefresher.listLeases().stream()
                                .filter(l -> l.leaseOwner().equals(TEST_TAKE_WORKER_ID))
                                .mapToDouble(Lease::throughputKBps)
                                .sum()
                        >= 100D,
                "Take worker should have received at least one lease with tighter absolute threshold");
    }

    @Test
    void performAssignment_absoluteThreshold_highThresholdValue_noRebalance() throws Exception {
        // Workers at 90% and 10% CPU with a high threshold (90). Fleet avg 50%.
        // Band is avg ±45 = [5%, 95%]. Both workers inside despite large CPU spread.
        // Operating range set to 100 so it does not interfere.
        final LeaseManagementConfig.WorkerUtilizationAwareAssignmentConfig config =
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 90);
        config.useAbsoluteReBalanceThreshold(true);
        createLeaseAssignmentManager(config, Duration.ofHours(1).toMillis(), System::nanoTime, Integer.MAX_VALUE);

        workerMetricsDAO.updateMetrics(createDummyWorkerMetrics("worker1", 90, 100));
        workerMetricsDAO.updateMetrics(createDummyWorkerMetrics("worker2", 10, 100));

        final Lease lease1 = createDummyLease("lease1", "worker1");
        lease1.throughputKBps(100D);
        final Lease lease2 = createDummyLease("lease2", "worker1");
        lease2.throughputKBps(200D);
        final Lease lease3 = createDummyLease("lease3", "worker2");
        lease3.throughputKBps(100D);
        populateLeasesInLeaseTable(lease1, lease2, lease3);

        leaseAssignmentManagerRunnable.run();

        assertEquals(
                2,
                leaseRefresher.listLeases().stream()
                        .filter(l -> l.leaseOwner().equals("worker1"))
                        .count(),
                "Worker1 should keep both leases — high threshold band covers entire CPU range");
    }

    @Test
    void performAssignment_absoluteThreshold_workerBelowLowerLimit_rebalanceTriggered() throws Exception {
        // Three workers at 63%, 63%, 50%. Fleet avg ~58.7%.
        // With absolute threshold of 10, band is [53.7%, 63.7%].
        // Worker3 at 50% is below lower limit 53.7% → triggers rebalancing.
        // Workers 1 and 2 at 63% are inside band (below 63.7%).
        // No worker is above upper limit — this isolates the below-lower trigger path.
        // Fallback logic picks the most loaded worker (63%) to yield leases.
        // Worker3 at 50% is below fleet avg → can receive leases.
        final LeaseManagementConfig.WorkerUtilizationAwareAssignmentConfig config =
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 10);
        config.useAbsoluteReBalanceThreshold(true);
        createLeaseAssignmentManager(config, Duration.ofHours(1).toMillis(), System::nanoTime, Integer.MAX_VALUE);

        workerMetricsDAO.updateMetrics(createDummyWorkerMetrics("worker1", 63, 100));
        workerMetricsDAO.updateMetrics(createDummyWorkerMetrics("worker2", 63, 100));
        workerMetricsDAO.updateMetrics(createDummyWorkerMetrics("worker3", 50, 100));

        // Many small leases to keep avg throughput per worker high,
        // so receiver-side extrapolation stays below fleet average.
        for (int i = 1; i <= 10; i++) {
            final Lease lease = createDummyLease("lease-w1-" + i, "worker1");
            lease.throughputKBps(100D);
            populateLeasesInLeaseTable(lease);
        }
        for (int i = 1; i <= 10; i++) {
            final Lease lease = createDummyLease("lease-w2-" + i, "worker2");
            lease.throughputKBps(100D);
            populateLeasesInLeaseTable(lease);
        }
        for (int i = 1; i <= 2; i++) {
            final Lease lease = createDummyLease("lease-w3-" + i, "worker3");
            lease.throughputKBps(100D);
            populateLeasesInLeaseTable(lease);
        }

        leaseAssignmentManagerRunnable.run();

        // Worker3 at 50% is below lower limit 53.7% → rebalancing triggers.
        // No worker above upper limit — only below-lower path fires.
        assertTrue(
                leaseRefresher.listLeases().stream()
                                .filter(l -> l.leaseOwner().equals("worker3"))
                                .count()
                        > 2,
                "Worker3 should receive leases — rebalancing triggered solely by worker below lower limit");
    }

    @Test
    void performAssignment_sameData_absoluteSkipsButRelativeTriggers() throws Exception {
        // Same workers and leases tested with both modes. Workers at 0.5% and 0.1% CPU.
        // Fleet avg 0.3%, threshold=10.
        // Absolute band: [-4.7%, 5.3%] → both inside → no trigger.
        // Relative band: [0.27%, 0.33%] → worker1 at 0.5% above 0.33% → triggers.

        // --- Part 1: Absolute mode — no trigger, leases unchanged ---
        final LeaseManagementConfig.WorkerUtilizationAwareAssignmentConfig absConfig =
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 10);
        absConfig.useAbsoluteReBalanceThreshold(true);
        createLeaseAssignmentManager(absConfig, Duration.ofHours(1).toMillis(), System::nanoTime, Integer.MAX_VALUE);

        workerMetricsDAO.updateMetrics(createDummyWorkerMetrics("worker1", 0.5, 80));
        workerMetricsDAO.updateMetrics(createDummyWorkerMetrics("worker2", 0.1, 80));

        final Lease lease1 = createDummyLease("lease1", "worker1");
        lease1.throughputKBps(0D);
        final Lease lease2 = createDummyLease("lease2", "worker1");
        lease2.throughputKBps(0D);
        final Lease lease3 = createDummyLease("lease3", "worker1");
        lease3.throughputKBps(0D);
        final Lease lease4 = createDummyLease("lease4", "worker1");
        lease4.throughputKBps(0D);
        final Lease lease5 = createDummyLease("lease5", "worker1");
        lease5.throughputKBps(0D);
        final Lease lease6 = createDummyLease("lease6", "worker2");
        lease6.throughputKBps(0D);
        populateLeasesInLeaseTable(lease1, lease2, lease3, lease4, lease5, lease6);

        leaseAssignmentManagerRunnable.run();

        assertEquals(
                5,
                leaseRefresher.listLeases().stream()
                        .filter(l -> l.leaseOwner().equals("worker1"))
                        .count(),
                "Absolute mode: Worker1 should keep all 5 leases — all workers within absolute threshold range");

        // --- Part 2: Relative mode — same leases still in table, triggers ---
        final LeaseManagementConfig.WorkerUtilizationAwareAssignmentConfig relConfig =
                getWorkerUtilizationAwareAssignmentConfig(Double.MAX_VALUE, 10);
        // useAbsoluteReBalanceThreshold defaults to false — relative mode
        createLeaseAssignmentManager(relConfig, Duration.ofHours(1).toMillis(), System::nanoTime, Integer.MAX_VALUE);

        leaseAssignmentManagerRunnable.run();

        assertTrue(
                leaseRefresher.listLeases().stream()
                                .filter(l -> l.leaseOwner().equals("worker1"))
                                .count()
                        < 5,
                "Relative mode: Worker1 should lose leases — worker1 at 0.5% is outside relative threshold range [0.27%, 0.33%]");
    }

    private void initializeFleetSegmentingHandlerMocks() {
        mockSegmentingHandler = mock((FleetSegmentingHandler.class));
        when(mockSegmentingHandler.getVersionHash()).thenReturn(TEST_VERSION_HASH.get("versionHash"));
        when(mockSegmentingHandler.isPrimaryVersionLeader()).thenReturn(true);
        when(mockSegmentingHandler.isWorkerVersionHashStale(any())).thenReturn(false);
        when(mockSegmentingHandler.isEnabled()).thenReturn(true);

        // default to returning the list of active worker metrics
        when(mockSegmentingHandler.filterWorkersOnVersionHash(any()))
                .thenAnswer(invocation -> invocation.getArgument(0));
    }
}
