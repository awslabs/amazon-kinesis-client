/*
 * Copyright 2024 Amazon.com, Inc. or its affiliates.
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

package software.amazon.kinesis.coordinator.assignment;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import lombok.Getter;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.CollectionUtils;
import software.amazon.awssdk.services.cloudwatch.model.StandardUnit;
import software.amazon.kinesis.annotations.KinesisClientInternalApi;
import software.amazon.kinesis.common.StreamIdentifier;
import software.amazon.kinesis.coordinator.LeaderDecider;
import software.amazon.kinesis.coordinator.assignment.helpers.InactiveLeasesHelper;
import software.amazon.kinesis.coordinator.assignment.helpers.LeaseOwnershipView;
import software.amazon.kinesis.coordinator.assignment.helpers.LeaseTableScanView;
import software.amazon.kinesis.coordinator.assignment.helpers.ShardEndLeaseDeletionHelper;
import software.amazon.kinesis.coordinator.assignment.helpers.ShardEndLeaseEvictionHelper;
import software.amazon.kinesis.coordinator.streamInfo.StreamIdCacheManager;
import software.amazon.kinesis.coordinator.streamInfo.StreamInfo;
import software.amazon.kinesis.leases.Lease;
import software.amazon.kinesis.leases.LeaseAssignmentStrategy;
import software.amazon.kinesis.leases.LeaseManagementConfig;
import software.amazon.kinesis.leases.LeaseRefresher;
import software.amazon.kinesis.leases.MultiStreamLease;
import software.amazon.kinesis.leases.exceptions.DependencyException;
import software.amazon.kinesis.leases.exceptions.InvalidStateException;
import software.amazon.kinesis.leases.exceptions.ProvisionedThroughputException;
import software.amazon.kinesis.metrics.MetricsFactory;
import software.amazon.kinesis.metrics.MetricsLevel;
import software.amazon.kinesis.metrics.MetricsScope;
import software.amazon.kinesis.metrics.MetricsUtil;
import software.amazon.kinesis.metrics.NullMetricsScope;
import software.amazon.kinesis.segmenting.FleetSegmentingHandler;
import software.amazon.kinesis.worker.metricstats.WorkerMetricStats;

import static java.util.Objects.isNull;
import static java.util.Objects.nonNull;

/**
 * Performs the LeaseAssignment for the application. This starts by loading the leases and workerMetrics from the
 * storage and then starts by assignment (in-memory) of expired and/or unassigned leases after which it tries to perform
 * balancing of load among the workers by re-assign leases.
 * In the end, performs actual assignment by writing to storage.
 */
@Slf4j
@RequiredArgsConstructor
@KinesisClientInternalApi
public final class LeaseAssignmentManager {

    /**
     * Default number of continuous failure execution after which leadership is released.
     */
    private static final int DEFAULT_FAILURE_COUNT_TO_SWITCH_LEADER = 3;

    private static final String FORCE_LEADER_RELEASE_METRIC_NAME = "ForceLeaderRelease";

    /**
     * Internal threadpool used to parallely perform assignment operation by calling storage.
     */
    private static final ExecutorService LEASE_ASSIGNMENT_CALL_THREAD_POOL =
            Executors.newFixedThreadPool(Runtime.getRuntime().availableProcessors());

    private static final String METRICS_LEASE_ASSIGNMENT_MANAGER = "LeaseAssignmentManager";
    // Fleet segmenting metrics, emitted only while segmenting is active.
    static final String METRIC_NUM_WORKERS_ON_PRIMARY_VERSION = "NumWorkersOnPrimaryVersion";
    static final String METRIC_NUM_WORKERS_ON_DEPLOYING_VERSION = "NumWorkersOnDeployingVersion";
    static final String METRIC_NUM_LEASE_REASSIGNMENTS_PRIMARY_VERSION = "NumOfLeaseReassignmentsPrimaryVersion";
    static final String METRIC_DEPLOYING_LEADER_RUNS_SKIPPED = "DeployingLeaderRunsSkipped";
    static final String METRIC_NUM_LEASE_REASSIGNMENTS_DEPLOYING_VERSION = "NumOfLeaseReassignmentsDeployingVersion";
    private static final String METRICS_INCOMPLETE_EXPIRED_LEASES_ASSIGNMENT =
            "LeaseAssignmentManager.IncompleteExpiredLeasesAssignment";

    private final LeaseRefresher leaseRefresher;
    private final LeaderDecider leaderDecider;
    private final LeaseManagementConfig.WorkerUtilizationAwareAssignmentConfig config;
    private final String currentWorkerId;
    private final Long leaseDurationMillis;
    private final MetricsFactory metricsFactory;
    private final ScheduledExecutorService executorService;
    private final Supplier<Long> nanoTimeProvider;
    private final int maxLeasesForWorker;
    private final LeaseManagementConfig.GracefulLeaseHandoffConfig gracefulLeaseHandoffConfig;
    private final LeaseAssignmentStrategy leaseAssignmentStrategy;
    private boolean tookOverLeadershipInThisRun = false;
    private final long leaseAssignmentIntervalMillis;
    private final StreamIdCacheManager streamIdCacheManager;
    private final LAMDataManager lamDataManager;
    private final FleetSegmentingHandler segmentingHandler;
    /** Queues the SHARD_END leases for deletion, and remembers which it queued in this leadership term. */
    private final ShardEndLeaseDeletionHelper shardEndLeaseDeletionHelper;

    /**
     * Lease snapshot class to reduce memory usage by only containing attributes
     * needed for subsequent checks rather than the entire lease.
     */
    @RequiredArgsConstructor
    private static class LeaseCounterSnapshot {
        final long leaseCounter;
        final long lastCounterIncrementNanos;
        final boolean shutdownRequested;
        final Long checkpointOwnerTimeoutTimestampMillis;
        final String leaseOwner;
        final String checkpointOwner;
    }

    private final Map<String, LeaseCounterSnapshot> prevRunLeasesState = new HashMap<>();

    private Future<?> managerFuture;

    private int noOfContinuousFailedAttempts = 0;
    private int lamRunCounter = 0;

    public synchronized void start() {
        if (isNull(managerFuture)) {
            // LAM can be dynamically started/stopped and restarted during MigrationStateMachine execution
            // so reset the flag to refresh the state before processing during a restart of LAM.
            tookOverLeadershipInThisRun = false;
            managerFuture = executorService.scheduleWithFixedDelay(
                    this::performAssignment, 0L, (int) (leaseAssignmentIntervalMillis), TimeUnit.MILLISECONDS);
            log.info("Started LeaseAssignmentManager using {}", leaseAssignmentStrategy);
            return;
        }
        log.info("LeaseAssignmentManager already running...");
    }

    public synchronized void stop() {
        if (nonNull(managerFuture)) {
            managerFuture.cancel(true);
            managerFuture = null;
            log.info("Completed shutdown of LeaseAssignmentManager");
            return;
        }
        log.info("LeaseAssignmentManager is not running...");
    }

    /**
     * Creates the MetricsScope for given {@param operation} by calling metricsFactory and falls back to
     * NullMetricsScope if failed to create MetricsScope.
     * @param operation Operation name for MetricsScope
     * @return instance of MetricsScope
     */
    private MetricsScope createMetricsScope(final String operation) {
        try {
            return MetricsUtil.createMetricsWithOperation(metricsFactory, operation);
        } catch (final Exception e) {
            log.error("Failed to create metrics scope defaulting to no metrics.", e);
            return new NullMetricsScope();
        }
    }

    private void performAssignment() {

        final MetricsScope metricsScope = createMetricsScope(METRICS_LEASE_ASSIGNMENT_MANAGER);
        final long startTime = System.currentTimeMillis();
        boolean success = false;

        try {

            // If the current worker is not leader, then do nothing as assignment is executed on leader.
            if (!leaderDecider.isLeader(currentWorkerId)) {
                if (this.tookOverLeadershipInThisRun) {
                    // A worker that loses leadership usually takes on more leases and needs the heap. The leader
                    // state is never read again until it is rebuilt on re-election, so release it now.
                    log.info("Worker {} lost leadership, clearing in-memory leader state.", currentWorkerId);
                    clearLeaderState();
                } else {
                    log.info("Current worker {} is not a leader, ignore", currentWorkerId);
                }
                this.tookOverLeadershipInThisRun = false;
                success = true;
                return;
            }

            if (!this.tookOverLeadershipInThisRun) {
                // This means that there was leader change, perform cleanup of state as this is leader switch.
                this.tookOverLeadershipInThisRun = true;
                this.lamRunCounter = 0;
                clearLeaderState();
            }
            log.info("Current worker {} is a leader, performing assignment", currentWorkerId);

            final InMemoryStorageView inMemoryStorageView = new InMemoryStorageView();

            final long loadStartTime = System.currentTimeMillis();
            inMemoryStorageView.loadInMemoryStorageView(metricsScope);
            segmentingHandler.setAllActiveWorkersOnThisVersion(
                    inMemoryStorageView.getActiveWorkerMetrics(), inMemoryStorageView.getWorkersOnVersionHash());
            MetricsUtil.addLatency(metricsScope, "LeaseAndWorkerMetricsLoad", loadStartTime, MetricsLevel.DETAILED);

            // A DeployingLeader whose segment is the whole active fleet has nothing of its own to balance: the
            // current Leader balances the same workers. Running anyway has two leaders moving the same leases, e.g.
            // at the end of a rollforward, when this worker took DeployingLeader before the new Leader's version
            // write landed. This worker doesn't move to Leader right away: FleetSegmentingHandler waits until two
            // assignment runs more than the worker version expiry apart (60 s by default) both find every active
            // worker on this version (isAllOnVersionConfirmed()), then moves at the next key re-evaluation.
            if (segmentingHandler.isEnabled()
                    && !inMemoryStorageView.isPrimaryVersionLeader()
                    && segmentingHandler.isAllActiveWorkersOnThisVersion()) {
                log.info(
                        "DeployingLeader {}: every active worker is on its version; skipping assignment this run.",
                        currentWorkerId);
                metricsScope.addData(METRIC_DEPLOYING_LEADER_RUNS_SKIPPED, 1, StandardUnit.COUNT, MetricsLevel.SUMMARY);
                success = true;
                return;
            }

            publishLeaseAndWorkerCountMetrics(metricsScope, inMemoryStorageView);
            // Which role this run is for, so DeployingLeader runs can be told apart from current Leader runs, and how
            // the active fleet splits between the two versions.
            if (segmentingHandler.isEnabled()) {
                metricsScope.addData(
                        inMemoryStorageView.isPrimaryVersionLeader() ? "PrimaryLeaderRuns" : "DeployingLeaderRuns",
                        1,
                        StandardUnit.COUNT,
                        MetricsLevel.SUMMARY);
                publishWorkersPerVersionMetrics(metricsScope, inMemoryStorageView);
            }

            updateLeasesLastCounterIncrementNanosAndLeaseShutdownTimeout(
                    inMemoryStorageView.getLeaseList(), inMemoryStorageView.getLeaseTableScanTime());

            // Classify the leases nobody is actively processing, and sort the ones to assign into assignment order.
            // This comes after updateLeasesLastCounterIncrementNanosAndLeaseShutdownTimeout, because whether a lease
            // is expired depends on the lastCounterIncrementNanos it sets. Sorting can come before the evictions
            // below: they only change the owner and leaseCounter of SHARD_END leases, never a checkpoint, so they
            // don't change which leases are expired or unassigned, or which of those are ready.
            final InactiveLeasesHelper inactiveLeasesHelper =
                    new InactiveLeasesHelper(inMemoryStorageView).classify().sort();
            final List<Lease> shardEndLeases = inactiveLeasesHelper.getShardEndLeases();
            final List<Lease> expiredOrUnAssignedLeases = inactiveLeasesHelper.getExpiredOrUnassignedLeases();

            // Evict the owned SHARD_END leases before building the decider, so the per-worker counts it sees include
            // the slots that were actually freed (VarianceBasedLeaseAssignmentDecider reads worker capacity in its
            // constructor). Throws (ending this run before any assignment) if too many evictions fail. The helper is
            // created for this run because it works on this run's in-memory view; it keeps nothing between runs.
            // This isn't limited to the primary version Leader, unlike assigning expired or unassigned leases: during
            // an
            // algorithm-migration deployment the DeployingLeader evicts too, so the change takes effect as soon as a
            // leader running it is elected. Two leaders evicting at once is safe. evictLease is conditional on the
            // lease's owner, so a lease the other leader already evicted fails the condition and is left alone, and
            // eviction leaves a lease unowned without giving it to another worker, so it never moves leases between
            // the two versions' workers. The primary then assigns the freed leases' ready children.
            new ShardEndLeaseEvictionHelper(leaseRefresher, LEASE_ASSIGNMENT_CALL_THREAD_POOL, inMemoryStorageView)
                    .parallelyEvictOwnedShardEndLeases(
                            shardEndLeases.stream()
                                    .filter(lease -> nonNull(lease.actualOwner()))
                                    .collect(Collectors.toList()),
                            metricsScope);

            final LeaseAssignmentDecider leaseAssignmentDecider = getLeaseAssignmentDecider(inMemoryStorageView);

            log.info("Total expiredOrUnassignedLeases count : {}", expiredOrUnAssignedLeases.size());
            metricsScope.addData(
                    "ExpiredLeases", expiredOrUnAssignedLeases.size(), StandardUnit.COUNT, MetricsLevel.SUMMARY);

            final long expiredAndUnassignedLeaseAssignmentStartTime = System.currentTimeMillis();

            if (inMemoryStorageView.isPrimaryVersionLeader()) {
                leaseAssignmentDecider.assignExpiredOrUnassignedLeases(expiredOrUnAssignedLeases);
                MetricsUtil.addLatency(
                        metricsScope,
                        "AssignExpiredOrUnassignedLeases",
                        expiredAndUnassignedLeaseAssignmentStartTime,
                        MetricsLevel.DETAILED);

                if (!expiredOrUnAssignedLeases.isEmpty()) {
                    // When expiredOrUnAssignedLeases is not empty, that means
                    // that we were not able to assign all expired or unassigned leases and hit the maxThroughput
                    // per worker for all workers.
                    log.warn("Not able to assign all expiredOrUnAssignedLeases");
                    metricsScope.addData(
                            "LeaseSpillover",
                            expiredOrUnAssignedLeases.size(),
                            StandardUnit.COUNT,
                            MetricsLevel.SUMMARY);
                }
            } else {
                log.info("Leader {} is on deploying version. Ignoring unassigned/expired leases", currentWorkerId);
            }

            if (shouldRunVarianceBalancing()) {
                final long balanceWorkerVarianceStartTime = System.currentTimeMillis();
                final int totalNewAssignmentBeforeWorkerVarianceBalancing =
                        inMemoryStorageView.leaseToNewAssignedWorkerMap.size();
                log.info(
                        "Running balanceWorkerVariance. isPrimaryVersionLeader=[{}] versionHash=[{}]",
                        inMemoryStorageView.isPrimaryVersionLeader(),
                        segmentingHandler.getVersionHash());
                leaseAssignmentDecider.balanceWorkerVariance();
                MetricsUtil.addLatency(
                        metricsScope, "BalanceWorkerVariance", balanceWorkerVarianceStartTime, MetricsLevel.DETAILED);
                final int reassignments = inMemoryStorageView.leaseToNewAssignedWorkerMap.size()
                        - totalNewAssignmentBeforeWorkerVarianceBalancing;
                metricsScope.addData(
                        "NumOfLeasesReassignment", reassignments, StandardUnit.COUNT, MetricsLevel.SUMMARY);
                if (segmentingHandler.isEnabled()) {
                    metricsScope.addData(
                            inMemoryStorageView.isPrimaryVersionLeader()
                                    ? METRIC_NUM_LEASE_REASSIGNMENTS_PRIMARY_VERSION
                                    : METRIC_NUM_LEASE_REASSIGNMENTS_DEPLOYING_VERSION,
                            reassignments,
                            StandardUnit.COUNT,
                            MetricsLevel.SUMMARY);
                }
            }

            if (inMemoryStorageView.leaseToNewAssignedWorkerMap.isEmpty()) {
                log.info("No new lease assignment performed in this iteration");
            }

            parallelyAssignLeases(inMemoryStorageView, metricsScope);
            // Queue every SHARD_END lease for deletion in this worker's LeaseCleanupManager. A lease is usually also
            // queued by the ShutdownTask of the worker that finished its shard, so the same lease can be cleaned up by
            // more than one LeaseCleanupManager. That's harmless; see ShardEndLeaseDeletionHelper. Like eviction, this
            // runs on both leaders during an algorithm-migration deployment, so each lease is queued by both.
            shardEndLeaseDeletionHelper.queueShardEndLeasesForDeletionIfNeeded(shardEndLeases, metricsScope);
            printPerWorkerLeases(inMemoryStorageView);
            success = true;
            noOfContinuousFailedAttempts = 0;
        } catch (final Throwable e) {
            // If the thread was interrupted (e.g., via stop()/cancel(true)), restore the interrupt flag
            // so the ScheduledExecutorService can detect the cancellation and stop re-scheduling.
            if (Thread.currentThread().isInterrupted()
                    || e instanceof InterruptedException
                    || (e instanceof CompletionException && e.getCause() instanceof InterruptedException)) {
                log.info("LeaseAssignmentManager interrupted, stopping assignment.", e);
                Thread.currentThread().interrupt();
            } else {
                log.error("LeaseAssignmentManager failed to perform lease assignment.", e);
                noOfContinuousFailedAttempts++;

                final boolean isError = e instanceof Error;
                final int failureThreshold = isError ? 1 : DEFAULT_FAILURE_COUNT_TO_SWITCH_LEADER;

                if (noOfContinuousFailedAttempts >= failureThreshold) {
                    log.error(
                            "Failed to perform assignment {} times in a row{}, releasing leadership from worker : {}",
                            failureThreshold,
                            isError ? " (Error detected)" : "",
                            currentWorkerId);
                    MetricsUtil.addCount(metricsScope, FORCE_LEADER_RELEASE_METRIC_NAME, 1, MetricsLevel.SUMMARY);
                    leaderDecider.releaseLeadershipIfHeld();
                }
            }
        } finally {
            MetricsUtil.addSuccessAndLatency(metricsScope, success, startTime, MetricsLevel.SUMMARY);
            MetricsUtil.endScope(metricsScope);
        }
    }

    private LeaseAssignmentDecider getLeaseAssignmentDecider(InMemoryStorageView inMemoryStorageView) {
        final LeaseAssignmentDecider leaseAssignmentDecider;
        if (leaseAssignmentStrategy == LeaseAssignmentStrategy.LEASE_COUNT_BASED) {
            leaseAssignmentDecider = new LeaseCountBasedLeaseAssignmentDecider(
                    inMemoryStorageView, maxLeasesForWorker, nanoTimeProvider);
        } else {
            leaseAssignmentDecider = new VarianceBasedLeaseAssignmentDecider(
                    inMemoryStorageView,
                    config.dampeningPercentage(),
                    config.reBalanceThresholdPercentage(),
                    config.allowThroughputOvershoot(),
                    config.useAbsoluteReBalanceThreshold());
        }
        return leaseAssignmentDecider;
    }

    private boolean shouldRunVarianceBalancing() {
        final boolean response = this.lamRunCounter == 0;
        /*
        To avoid lamRunCounter grow large, keep it within [0,varianceBalancingFrequency).
        If varianceBalancingFrequency is 5 lamRunCounter value will be within 0 to 4 and method return true when
        lamRunCounter is 0.
         */
        this.lamRunCounter = (this.lamRunCounter + 1) % config.varianceBalancingFrequency();
        return response;
    }

    private void printPerWorkerLeases(final InMemoryStorageView storageView) {
        storageView.getActiveWorkerIdSet().forEach(activeWorkerId -> {
            log.info(
                    "Worker : {} and total leases : {} and totalThroughput : {}",
                    activeWorkerId,
                    Optional.ofNullable(storageView.getWorkerToLeasesMap().get(activeWorkerId))
                            .orElse(Collections.EMPTY_SET)
                            .size(),
                    storageView.getWorkerToTotalAssignedThroughputMap().get(activeWorkerId));
        });
    }

    private void parallelyAssignLeases(final InMemoryStorageView inMemoryStorageView, final MetricsScope metricsScope) {
        final AtomicInteger failedAssignmentCounter = new AtomicInteger(0);
        final long startTime = System.currentTimeMillis();
        boolean success = false;
        try {
            CompletableFuture.allOf(inMemoryStorageView.getLeaseToNewAssignedWorkerMap().entrySet().stream()
                            // ignore leases that are heartbeating and pending graceful shutdown checkpoint.
                            .filter(entry -> !entry.getKey().blockedOnPendingCheckpoint(getNanoTimeMillis()))
                            .map(entry -> CompletableFuture.supplyAsync(
                                    () -> {
                                        try {
                                            final Lease lease = entry.getKey();
                                            if (gracefulLeaseHandoffConfig.isGracefulLeaseHandoffEnabled()
                                                    && lease.isEligibleForGracefulShutdown()) {
                                                return handleGracefulLeaseHandoff(
                                                        lease, entry.getValue(), failedAssignmentCounter);
                                            } else {
                                                return handleRegularLeaseAssignment(
                                                        lease, entry.getValue(), failedAssignmentCounter);
                                            }
                                        } catch (Exception e) {
                                            throw new CompletionException(e);
                                        }
                                    },
                                    LEASE_ASSIGNMENT_CALL_THREAD_POOL))
                            .toArray(CompletableFuture[]::new))
                    .join();
            success = true;
        } finally {
            MetricsUtil.addCount(
                    metricsScope, "FailedAssignmentCount", failedAssignmentCounter.get(), MetricsLevel.DETAILED);
            MetricsUtil.addSuccessAndLatency(
                    metricsScope, "ParallelyAssignLeases", success, startTime, MetricsLevel.DETAILED);
        }
    }

    private boolean handleGracefulLeaseHandoff(Lease lease, String newOwner, AtomicInteger failedAssignmentCounter)
            throws ProvisionedThroughputException, InvalidStateException, DependencyException {
        final boolean response = leaseRefresher.initiateGracefulLeaseHandoff(lease, newOwner);
        if (response) {
            // new handoff assignment. add the timeout.
            lease.checkpointOwnerTimeoutTimestampMillis(getCheckpointOwnerTimeoutTimestampMillis());
            resolveStreamId(lease);
        } else {
            failedAssignmentCounter.incrementAndGet();
        }
        return response;
    }

    private boolean handleRegularLeaseAssignment(Lease lease, String newOwner, AtomicInteger failedAssignmentCounter)
            throws ProvisionedThroughputException, InvalidStateException, DependencyException {
        final boolean response = leaseRefresher.assignLease(lease, newOwner);
        if (response) {
            // Successful assignment updates the leaseCounter, update the nanoTime for counter update.
            lease.lastCounterIncrementNanos(nanoTimeProvider.get());
            resolveStreamId(lease);
        } else {
            failedAssignmentCounter.incrementAndGet();
        }
        return response;
    }

    /**
     * Publishes the number of active workers on this leader's version, so each leader reports only its own segment
     * and nothing is published twice. The current leader publishes NumWorkersOnPrimaryVersion: workers on its hash
     * plus workers with no or a stale hash (old or rolled-back code). The deploying leader publishes
     * NumWorkersOnDeployingVersion: workers on its own fresh hash.
     */
    private void publishWorkersPerVersionMetrics(
            final MetricsScope metricsScope, final InMemoryStorageView inMemoryStorageView) {
        // The leader's segment: the same set of workers the deciders balance (leaseTakingCandidates).
        final int workersInSegment =
                inMemoryStorageView.getLeaseTakingCandidates().size();
        metricsScope.addData(
                inMemoryStorageView.isPrimaryVersionLeader()
                        ? METRIC_NUM_WORKERS_ON_PRIMARY_VERSION
                        : METRIC_NUM_WORKERS_ON_DEPLOYING_VERSION,
                workersInSegment,
                StandardUnit.COUNT,
                MetricsLevel.SUMMARY);
    }

    private void publishLeaseAndWorkerCountMetrics(
            final MetricsScope metricsScope, final InMemoryStorageView inMemoryStorageView) {
        // Names of the metrics are kept in sync with what is published in LeaseTaker.
        metricsScope.addData(
                "TotalLeases", inMemoryStorageView.leaseList.size(), StandardUnit.COUNT, MetricsLevel.SUMMARY);
        metricsScope.addData(
                "NumWorkers", inMemoryStorageView.activeWorkerMetrics.size(), StandardUnit.COUNT, MetricsLevel.SUMMARY);
    }

    // Method updates all new leases with currentTime if the counter is updated since last run else keeps whatever
    // was prev and update the prevRunLeasesState
    private void updateLeasesLastCounterIncrementNanosAndLeaseShutdownTimeout(
            final List<Lease> leaseList, final Long scanTime) {
        for (final Lease lease : leaseList) {
            final LeaseCounterSnapshot prev = prevRunLeasesState.get(lease.leaseKey());

            // make sure lease shutdown timeouts are tracked.
            if (lease.shutdownRequested()) {
                // previous and current leases might have same next and checkpoint owners but there is no
                // guarantee that the latest shutdown is the same shutdown in the previous lease for example
                // some other leaders change the lease states while this worker waiting for it's LAM run.
                // This is the best effort to prevent marking the incorrect timeout.
                if (isNull(prev) || !prev.shutdownRequested || !isSameOwners(lease, prev)) {
                    // Add new value if previous is null, previous lease is not shutdown pending or the owners
                    // don't match
                    lease.checkpointOwnerTimeoutTimestampMillis(getCheckpointOwnerTimeoutTimestampMillis());
                } else {
                    lease.checkpointOwnerTimeoutTimestampMillis(prev.checkpointOwnerTimeoutTimestampMillis);
                }
            }

            if (isNull(prev)) {
                lease.lastCounterIncrementNanos(
                        isNull(lease.actualOwner())
                                // This is an unassigned lease, mark as 0L that puts this in first in assignment order
                                ? 0L
                                : scanTime);
            } else {
                lease.lastCounterIncrementNanos(
                        lease.leaseCounter() > prev.leaseCounter ? scanTime : prev.lastCounterIncrementNanos);
            }
        }
        prevRunLeasesState.clear();
        for (Lease lease : leaseList) {
            prevRunLeasesState.put(
                    lease.leaseKey(),
                    new LeaseCounterSnapshot(
                            lease.leaseCounter(),
                            lease.lastCounterIncrementNanos(),
                            lease.shutdownRequested(),
                            lease.checkpointOwnerTimeoutTimestampMillis(),
                            lease.leaseOwner(),
                            lease.checkpointOwner()));
        }
    }

    /**
     * Clears the state kept between assignment runs. Called when this worker becomes leader, so a new leadership
     * term starts fresh, and when it loses leadership, so the memory can be reclaimed.
     */
    private void clearLeaderState() {
        prevRunLeasesState.clear();
        shardEndLeaseDeletionHelper.clearQueuedLeaseKeys();
        noOfContinuousFailedAttempts = 0;
    }

    @VisibleForTesting
    int getPrevRunLeasesStateSize() {
        return prevRunLeasesState.size();
    }

    // Resolves and caches the stream ID for a given lease during lease acquisition.
    // If resolution fails, it will be retried when the stream ID is actually needed for processing.
    private void resolveStreamId(Lease lease) {
        try {
            StreamIdentifier streamIdentifier = null;
            if (lease instanceof MultiStreamLease) {
                streamIdentifier = StreamIdentifier.multiStreamInstance(
                        StreamInfo.multiStreamLeaseKeyToStreamIdentifier(lease.leaseKey()));
            }
            streamIdCacheManager.resolveStreamId(streamIdentifier);
        } catch (Exception e) {
            // we don't want leaseTaker to be blocked, streamId resolution can be retried when streamId is needed
            log.warn("Failed to resolve stream id for lease key {}", lease.leaseKey(), e);
        }
    }

    /**
     * In memory view of the leases and workerMetrics.
     * This class supports queries (e.g., leases assigned to worker or total throughout assigned to worker).
     */
    @Getter
    class InMemoryStorageView implements LeaseTableScanView, LeaseOwnershipView {

        // This is in-memory view of the workerToLeaseMapping, this is updated in-memory before actual
        // changes to storage.
        private final Map<String, Set<Lease>> workerToLeasesMap = new HashMap<>();
        /**
         * This is computed initially after the loading leases and then updated when the
         * {@link InMemoryStorageView#performLeaseAssignment} is called.
         */
        private final Map<String, Double> workerToTotalAssignedThroughputMap = new HashMap<>();
        /**
         * Captures the new assignment done during the lifecycle of single run.
         */
        private final Map<Lease, String> leaseToNewAssignedWorkerMap = new HashMap<>();

        /**
         * List of all leases in the application.
         */
        private List<Lease> leaseList;
        /**
         * List of active worker metrics eligible for lease assignment. The {@link LAMDataManager}
         * provides valid, non-expired metrics; LAM further excludes workers with failing metrics.
         */
        private List<WorkerMetricStats> activeWorkerMetrics;
        /**
         * List of active workers ids.
         */
        private Set<String> activeWorkerIdSet;
        /**
         * Wall time in nanoseconds when the lease table scan was completed.
         */
        private long leaseTableScanTime = 0L;
        /**
         * Average throughput per worker that this leader balances towards. For the primary version Leader (and with
         * segmenting off) it is all leases' throughput over all active workers. For the DeployingLeader it is the
         * throughput of the leases its own workers hold over the number of its own workers, so it describes the same
         * set of workers as {@link #assignableLeaseCount}.
         */
        private double targetAverageThroughput;

        // Segment views computed once at the end of loadInMemoryStorageView.

        /**
         * Whether this leader is the primary version Leader (it holds the Leader lock) or the DeployingLeader in this
         * run. Fixed at load time.
         */
        private boolean isPrimaryVersionLeader = true;

        private List<WorkerMetricStats> workersOnVersionHash = Collections.emptyList();
        private List<WorkerMetricStats> workersWithNoVersionHash = Collections.emptyList();
        /**
         * Workers that the LeaseAssignmentDecider can assign leases to. This list is used to calculate the fleet
         * average for each metric. All active workers for the primary version Leader; for the DeployingLeader, only
         * the workers on its version.
         */
        private List<WorkerMetricStats> assignableWorkers = Collections.emptyList();
        /**
         * Number of leases this leader can assign. The primary version Leader can assign unassigned leases and all
         * owned leases; the DeployingLeader can only assign leases whose owner is on its version.
         */
        private long assignableLeaseCount = 0L;
        /**
         * Workers this leader may take leases from. Workers on the other version are always excluded, so the two
         * leaders never move each other's leases.
         * <ul>
         *     <li>The primary version Leader takes from workers on its own version hash and from workers with no (or
         *     a stale) version hash, such as workers running pre-segmenting code.</li>
         *     <li>The DeployingLeader takes only from workers on its own version hash. A DeployingLeader exists only
         *     while a deploy is in progress, and by then every worker in the fleet runs segmenting code and reports a
         *     version, so there should be no workers without a version. If there are any, they are left to the
         *     primary version Leader.</li>
         * </ul>
         */
        private List<WorkerMetricStats> leaseTakingCandidates = Collections.emptyList();

        @Override
        public long getLeaseDurationMillis() {
            return leaseDurationMillis;
        }

        /**
         * Update {@ref inMemoryWorkerToLeasesMapping} with the change in ownership and update newLeaseAssignmentMap
         *
         * @param lease lease changing assignment
         * @param newOwner new owner of the lease
         */
        public void performLeaseAssignment(final Lease lease, final String newOwner) {
            removeLeaseFromOwner(lease);
            addLeaseToOwner(lease, newOwner);
            leaseToNewAssignedWorkerMap.put(lease, newOwner);
        }

        /** Removes a lease, and its throughput, from the worker it's counted under (its actualOwner). */
        @Override
        public void removeLeaseFromOwner(final Lease lease) {
            final String existingOwner = lease.actualOwner();
            workerToLeasesMap.get(existingOwner).remove(lease);
            updateWorkerThroughput(existingOwner, -lease.throughputKBps());
        }

        /** Adds a lease, and its throughput, to the given worker (null for unowned). */
        @Override
        public void addLeaseToOwner(final Lease lease, final String owner) {
            workerToLeasesMap.computeIfAbsent(owner, worker -> new HashSet<>()).add(lease);
            updateWorkerThroughput(owner, lease.throughputKBps());
        }

        /**
         * Loads leases and worker metrics via {@link LAMDataManager} and populates data structures
         * used in lease assignment.
         *
         * <p>The {@link LAMDataSnapshot} returned by the manager contains valid, non-expired worker
         * metrics. This method further filters out workers with failing metrics before using them
         * for assignment decisions.</p>
         */
        public void loadInMemoryStorageView(final MetricsScope metricsScope) {
            final LAMDataSnapshot snapshot = lamDataManager.loadData(metricsScope);

            this.leaseList = snapshot.getLeases();
            this.leaseTableScanTime = nanoTimeProvider.get();
            log.info("Total Leases available : {}", leaseList.size());

            // The snapshot contains valid, non-expired worker metrics from the manager.
            // Filter out workers with failing metrics — those should not receive new assignments.
            final List<WorkerMetricStats> workerMetricsFromSnapshot = snapshot.getWorkerMetricStats();
            log.info("Total valid WorkerMetricStats from manager: {}", workerMetricsFromSnapshot.size());

            final long countOfWorkersWithFailingMetric = workerMetricsFromSnapshot.stream()
                    .filter(WorkerMetricStats::isAnyWorkerMetricFailing)
                    .count();
            if (countOfWorkersWithFailingMetric > 0) {
                metricsScope.addData(
                        "NumWorkersWithFailingWorkerMetric",
                        countOfWorkersWithFailingMetric,
                        StandardUnit.COUNT,
                        MetricsLevel.SUMMARY);
            }

            this.activeWorkerMetrics = workerMetricsFromSnapshot.stream()
                    .filter(wm -> !wm.isAnyWorkerMetricFailing())
                    .collect(Collectors.toList());
            log.info("Total active WorkerMetricStats (excluding failing): {}", activeWorkerMetrics.size());

            final double averageLeaseThroughput = leaseList.stream()
                    .filter(lease -> nonNull(lease.throughputKBps()))
                    .mapToDouble(Lease::throughputKBps)
                    .average()
                    // If none of the leases has any value, that means its app
                    // startup time and thus assigns 0 in that case to start with.
                    .orElse(0D);

            leaseList.forEach(lease -> {
                if (isNull(lease.throughputKBps())) {
                    // If the lease is unassigned, it will not have any throughput value, use average throughput
                    // as good enough value to start with.
                    lease.throughputKBps(averageLeaseThroughput);
                }
                workerToLeasesMap
                        .computeIfAbsent(lease.actualOwner(), workerId -> new HashSet<>())
                        .add(lease);
                updateWorkerThroughput(lease.actualOwner(), lease.throughputKBps());
            });

            // Compute the segment views once per run. Every decision in the run then uses the same answer, instead
            // of calling isPrimaryVersionLeader() 6-10 times and possibly getting different answers mid-run.
            // Workers are fixed after load and lease moves stay within the assignable workers, so these
            // don't change during the run.
            this.isPrimaryVersionLeader = segmentingHandler.isPrimaryVersionLeader();
            this.workersOnVersionHash = segmentingHandler.isEnabled()
                    ? segmentingHandler.filterWorkersOnVersionHash(activeWorkerMetrics)
                    : activeWorkerMetrics;
            this.workersWithNoVersionHash =
                    segmentingHandler.filterWorkersWithNoOrStaleVersionHash(activeWorkerMetrics);
            this.assignableWorkers = isPrimaryVersionLeader ? activeWorkerMetrics : workersOnVersionHash;
            this.assignableLeaseCount = computeAssignableLeaseCount();
            this.leaseTakingCandidates = computeLeaseTakingCandidates();
            this.targetAverageThroughput = computeTargetAverageThroughput(averageLeaseThroughput);

            this.activeWorkerIdSet = new HashSet<>();
            // Calculate initial ratio
            this.activeWorkerMetrics.forEach(workerMetrics -> {
                activeWorkerIdSet.add(workerMetrics.getWorkerId());
                workerMetrics.setEmaAlpha(config.workerMetricsEMAAlpha());
                if (workerMetrics.isUsingDefaultWorkerMetric()) {
                    setOperatingRangeAndWorkerMetricsDataForDefaultWorker(
                            workerMetrics,
                            getTotalAssignedThroughput(workerMetrics.getWorkerId()) / targetAverageThroughput);
                }
            });
        }

        private double computeTargetAverageThroughput(final double averageLeaseThroughput) {
            if (isPrimaryVersionLeader) {
                return averageLeaseThroughput * leaseList.size() / Math.max(1, activeWorkerMetrics.size());
            }
            final double segmentThroughput = assignableWorkers.stream()
                    .mapToDouble(worker -> getTotalAssignedThroughput(worker.getWorkerId()))
                    .sum();
            return segmentThroughput / Math.max(1, assignableWorkers.size());
        }

        private List<WorkerMetricStats> computeLeaseTakingCandidates() {
            if (!isPrimaryVersionLeader) {
                if (!workersWithNoVersionHash.isEmpty()) {
                    log.warn(
                            "DeployingLeader found {} active workers with no or a stale version hash; leaving them to "
                                    + "the primary version Leader",
                            workersWithNoVersionHash.size());
                }
                return workersOnVersionHash;
            }
            final Set<String> seenWorkerIds = new HashSet<>();
            return Stream.concat(workersOnVersionHash.stream(), workersWithNoVersionHash.stream())
                    .filter(worker -> seenWorkerIds.add(worker.getWorkerId()))
                    .collect(Collectors.toList());
        }

        private long computeAssignableLeaseCount() {
            if (isPrimaryVersionLeader) {
                return leaseList.size();
            }
            final Set<String> assignableWorkerIds = assignableWorkers.stream()
                    .map(WorkerMetricStats::getWorkerId)
                    .collect(Collectors.toSet());
            return leaseList.stream()
                    .map(Lease::actualOwner)
                    .filter(Objects::nonNull)
                    .filter(assignableWorkerIds::contains)
                    .count();
        }

        private void updateWorkerThroughput(final String workerId, final double leaseThroughput) {
            double value = workerToTotalAssignedThroughputMap.computeIfAbsent(workerId, worker -> (double) 0L);
            workerToTotalAssignedThroughputMap.put(workerId, value + leaseThroughput);
        }

        private void setOperatingRangeAndWorkerMetricsDataForDefaultWorker(
                final WorkerMetricStats workerMetrics, final Double ratio) {
            // for workers with default WorkerMetricStats, the operating range ceiling of 100 represents the
            // target throughput. This way, with either heterogeneous or homogeneous fleets
            // of explicit WorkerMetricStats and default WorkerMetricStats applications, load will be evenly
            // distributed.
            log.info(
                    "Worker [{}] is using default WorkerMetricStats, setting initial utilization ratio to [{}].",
                    workerMetrics.getWorkerId(),
                    ratio);
            workerMetrics.setOperatingRange(ImmutableMap.of("T", ImmutableList.of(100L)));
            workerMetrics.setMetricStats(ImmutableMap.of("T", ImmutableList.of(ratio * 100, ratio * 100)));
        }

        /**
         * Looks at inMemoryWorkerToLeasesMapping for lease assignment and figures out if there is room considering
         * any new assignment that would have happened.
         */
        public boolean isWorkerTotalThroughputLessThanMaxThroughput(final String workerId) {
            return getTotalAssignedThroughput(workerId) <= config.maxThroughputPerHostKBps();
        }

        /**
         * Looks at inMemoryWorkerToLeasesMapping for lease assignment of a worker and returns true if the worker has
         * no leases assigned or less than maxNumberOfLeasesPerHost else false.
         */
        public boolean isWorkerAssignedLeasesLessThanMaxLeases(final String workerId) {
            final Set<Lease> assignedLeases = workerToLeasesMap.get(workerId);
            if (CollectionUtils.isEmpty(assignedLeases)) {
                // There are no leases assigned to the worker, that means its less than maxNumberOfLeasesPerHost.
                return true;
            } else {
                return assignedLeases.size() < maxLeasesForWorker;
            }
        }

        public Double getTotalAssignedThroughput(final String workerId) {
            return workerToTotalAssignedThroughputMap.getOrDefault(workerId, 0D);
        }
    }

    private long getCheckpointOwnerTimeoutTimestampMillis() {
        // this is a future timestamp in millis that the graceful lease handoff shutdown can be considered
        // expired. LeaseDurationMillis is used here to account for how long it might take for the
        // lease owner to receive the shutdown signal before executing shutdown.
        return getNanoTimeMillis()
                + gracefulLeaseHandoffConfig.gracefulLeaseHandoffTimeoutMillis()
                + leaseDurationMillis;
    }

    private long getNanoTimeMillis() {
        // this is not a wall clock time. But if we stick with using this time provider for calculating the elapsed
        // time it should be okay to use in checkpoint expiration calculation.
        return TimeUnit.NANOSECONDS.toMillis(nanoTimeProvider.get());
    }

    private static boolean isSameOwners(Lease currentLease, LeaseCounterSnapshot previousLease) {
        return Objects.equals(currentLease.leaseOwner(), previousLease.leaseOwner)
                && Objects.equals(currentLease.checkpointOwner(), previousLease.checkpointOwner);
    }
}
