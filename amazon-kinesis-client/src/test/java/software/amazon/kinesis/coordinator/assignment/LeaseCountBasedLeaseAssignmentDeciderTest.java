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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import software.amazon.kinesis.leases.Lease;
import software.amazon.kinesis.worker.metricstats.WorkerMetricStats;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class LeaseCountBasedLeaseAssignmentDeciderTest {

    @Mock
    private LeaseAssignmentManager.InMemoryStorageView inMemoryStorageView;

    private LeaseCountBasedLeaseAssignmentDecider decider;
    private static final int MAX_LEASES_FOR_WORKER = 10;
    private static final long CURRENT_TIME_NANOS = TimeUnit.MILLISECONDS.toNanos(10000L);
    private final Supplier<Long> nanoTimeProvider = () -> CURRENT_TIME_NANOS;

    private LeaseCountBasedLeaseAssignmentDecider createDecider(Set<String> workerIds) {
        stubAssignableWorkers(workerIds);
        return new LeaseCountBasedLeaseAssignmentDecider(inMemoryStorageView, MAX_LEASES_FOR_WORKER, nanoTimeProvider);
    }

    /**
     * Stubs the workers the decider balances across. The decider reads them from getAssignableWorkers() and
     * getLeaseTakingCandidates(), which return only the leader's segment when fleet segmenting is active.
     */
    private void stubAssignableWorkers(Set<String> workerIds) {
        List<WorkerMetricStats> workerMetrics = workerIds.stream()
                .map(id -> {
                    WorkerMetricStats stats = new WorkerMetricStats();
                    stats.setWorkerId(id);
                    stats.setMetricStats(new HashMap<>());
                    return stats;
                })
                .collect(Collectors.toList());
        when(inMemoryStorageView.getAssignableWorkers()).thenReturn(workerMetrics);
        when(inMemoryStorageView.getWorkersOnVersionHash()).thenReturn(workerMetrics);
        when(inMemoryStorageView.getLeaseTakingCandidates()).thenReturn(workerMetrics);
        when(inMemoryStorageView.isWorkerTotalThroughputLessThanMaxThroughput(anyString()))
                .thenReturn(true);
        when(inMemoryStorageView.isWorkerAssignedLeasesLessThanMaxLeases(anyString()))
                .thenReturn(true);
    }

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        decider =
                new LeaseCountBasedLeaseAssignmentDecider(inMemoryStorageView, MAX_LEASES_FOR_WORKER, nanoTimeProvider);
    }

    @Test
    void assignExpiredOrUnassignedLeases_emptyList_noAssignments() {
        List<Lease> emptyList = new ArrayList<>();
        when(inMemoryStorageView.getWorkerToLeasesMap()).thenReturn(new HashMap<>());
        when(inMemoryStorageView.getActiveWorkerIdSet()).thenReturn(new HashSet<>());
        when(inMemoryStorageView.getLeaseList()).thenReturn(new ArrayList<>());

        LeaseCountBasedLeaseAssignmentDecider decider = createDecider(new HashSet<>());
        decider.assignExpiredOrUnassignedLeases(emptyList);

        verify(inMemoryStorageView, never()).performLeaseAssignment(any(), any());
    }

    @Test
    void assignExpiredOrUnassignedLeases_singleWorker_assignsAllLeases() {
        // Setup
        Lease lease1 = createLease("lease1", null, 100L);
        Lease lease2 = createLease("lease2", null, 200L);
        List<Lease> unassignedLeases = new ArrayList<>(Arrays.asList(lease1, lease2));

        Map<String, Set<Lease>> workerToLeasesMap = new HashMap<>();
        workerToLeasesMap.put("worker1", new HashSet<>());

        when(inMemoryStorageView.getWorkerToLeasesMap()).thenReturn(workerToLeasesMap);
        when(inMemoryStorageView.getActiveWorkerIdSet()).thenReturn(Collections.singleton("worker1"));
        when(inMemoryStorageView.getLeaseList()).thenReturn(Arrays.asList(lease1, lease2));

        LeaseCountBasedLeaseAssignmentDecider decider = createDecider(Collections.singleton("worker1"));

        // Execute
        decider.assignExpiredOrUnassignedLeases(unassignedLeases);

        // Verify
        verify(inMemoryStorageView).performLeaseAssignment(lease1, "worker1");
        verify(inMemoryStorageView).performLeaseAssignment(lease2, "worker1");
        assertTrue(unassignedLeases.isEmpty());
    }

    @Test
    void assignExpiredOrUnassignedLeases_multipleWorkers_distributesEvenly() {
        // Setup
        Lease lease1 = createLease("lease1", null, 100L);
        Lease lease2 = createLease("lease2", null, 200L);
        Lease lease3 = createLease("lease3", null, 300L);
        List<Lease> unassignedLeases = new ArrayList<>(Arrays.asList(lease1, lease2, lease3));

        Map<String, Set<Lease>> workerToLeasesMap = new HashMap<>();
        workerToLeasesMap.put("worker1", new HashSet<>());
        workerToLeasesMap.put("worker2", new HashSet<>());

        Set<String> workers = new HashSet<>();
        workers.add("worker1");
        workers.add("worker2");

        when(inMemoryStorageView.getWorkerToLeasesMap()).thenReturn(workerToLeasesMap);
        when(inMemoryStorageView.getActiveWorkerIdSet()).thenReturn(workers);
        when(inMemoryStorageView.getLeaseList()).thenReturn(Arrays.asList(lease1, lease2, lease3));

        LeaseCountBasedLeaseAssignmentDecider decider = createDecider(workers);

        // Execute
        decider.assignExpiredOrUnassignedLeases(unassignedLeases);

        // Verify assignments (should distribute evenly)
        verify(inMemoryStorageView, times(3)).performLeaseAssignment(any(), any());
        assertTrue(unassignedLeases.isEmpty());
    }

    @Test
    void balanceWorkerVariance_evenDistribution_noRebalancing() {
        // Setup - already balanced
        Lease lease1 = createLease("lease1", "worker1", 100L);
        Lease lease2 = createLease("lease2", "worker2", 200L);

        Map<String, Set<Lease>> workerToLeasesMap = new HashMap<>();
        Set<Lease> worker1Leases = new HashSet<>();
        worker1Leases.add(lease1);
        Set<Lease> worker2Leases = new HashSet<>();
        worker2Leases.add(lease2);
        workerToLeasesMap.put("worker1", worker1Leases);
        workerToLeasesMap.put("worker2", worker2Leases);

        Set<String> workers = new HashSet<>();
        workers.add("worker1");
        workers.add("worker2");

        when(inMemoryStorageView.getWorkerToLeasesMap()).thenReturn(workerToLeasesMap);
        when(inMemoryStorageView.getActiveWorkerIdSet()).thenReturn(workers);
        when(inMemoryStorageView.getLeaseList()).thenReturn(Arrays.asList(lease1, lease2));

        LeaseCountBasedLeaseAssignmentDecider decider = createDecider(workers);

        // Execute
        decider.balanceWorkerVariance();

        // Verify no rebalancing occurred
        verify(inMemoryStorageView, never()).performLeaseAssignment(any(), any());
    }

    @Test
    void balanceWorkerVariance_unbalanced_rebalances() {
        // Setup - worker1 has 2 leases, worker2 has 0
        Lease lease1 = createLease("lease1", "worker1", 100L);
        Lease lease2 = createLease("lease2", "worker1", 200L);

        Map<String, Set<Lease>> workerToLeasesMap = new HashMap<>();
        Set<Lease> worker1Leases = new HashSet<>();
        worker1Leases.add(lease1);
        worker1Leases.add(lease2);
        workerToLeasesMap.put("worker1", worker1Leases);
        workerToLeasesMap.put("worker2", new HashSet<>());

        Set<String> workers = new HashSet<>();
        workers.add("worker1");
        workers.add("worker2");

        when(inMemoryStorageView.getWorkerToLeasesMap()).thenReturn(workerToLeasesMap);
        when(inMemoryStorageView.getActiveWorkerIdSet()).thenReturn(workers);
        when(inMemoryStorageView.getLeaseList()).thenReturn(Arrays.asList(lease1, lease2));

        LeaseCountBasedLeaseAssignmentDecider decider = createDecider(workers);

        // Execute
        decider.balanceWorkerVariance();

        // Verify one lease is transferred from worker1 to worker2
        verify(inMemoryStorageView).performLeaseAssignment(any(), eq("worker2"));
    }

    @Test
    void sequentialAssignmentAndBalancing_worksWithUpdatedWorkerToLeasesMap() {
        // Setup - 3 expired leases and 2 workers, worker1 already has 2 leases
        Lease existingLease1 = createLease("existing1", "worker1", 40L);
        Lease existingLease2 = createLease("existing2", "worker1", 50L);
        Lease expiredLease1 = createLease("expired1", null, 100L);
        Lease expiredLease2 = createLease("expired2", null, 200L);
        Lease expiredLease3 = createLease("expired3", null, 300L);

        List<Lease> expiredLeases = new ArrayList<>(Arrays.asList(expiredLease1, expiredLease2, expiredLease3));

        // Initial state: worker1 has 2 leases, worker2 has 0
        Map<String, Set<Lease>> initialWorkerToLeasesMap = new HashMap<>();
        Set<Lease> worker1InitialLeases = new HashSet<>();
        worker1InitialLeases.add(existingLease1);
        worker1InitialLeases.add(existingLease2);
        initialWorkerToLeasesMap.put("worker1", worker1InitialLeases);
        initialWorkerToLeasesMap.put("worker2", new HashSet<>());

        Set<String> workers = new HashSet<>();
        workers.add("worker1");
        workers.add("worker2");

        when(inMemoryStorageView.getActiveWorkerIdSet()).thenReturn(workers);
        when(inMemoryStorageView.getLeaseList())
                .thenReturn(Arrays.asList(existingLease1, existingLease2, expiredLease1, expiredLease2, expiredLease3));
        when(inMemoryStorageView.getWorkerToLeasesMap()).thenReturn(initialWorkerToLeasesMap);

        LeaseCountBasedLeaseAssignmentDecider decider = createDecider(workers);

        // Simulate performLeaseAssignment updating the map
        doAnswer(invocation -> {
                    Lease lease = invocation.getArgument(0);
                    String workerId = invocation.getArgument(1);
                    // Simulate the real behavior of moving lease between workers
                    initialWorkerToLeasesMap.get(workerId).add(lease);
                    return null;
                })
                .when(inMemoryStorageView)
                .performLeaseAssignment(any(), any());

        // Execute expired lease assignment first
        decider.assignExpiredOrUnassignedLeases(expiredLeases);

        // Verify expired leases were assigned
        verify(inMemoryStorageView, times(3)).performLeaseAssignment(any(), any());
        assertTrue(expiredLeases.isEmpty());

        // Now execute variance balancing - should use updated workerToLeasesMap
        decider.balanceWorkerVariance();

        // Should have no more assignment after assigning expired leases.
        verify(inMemoryStorageView, atLeast(3)).performLeaseAssignment(any(), any());
    }

    @Test
    void assignExpiredOrUnassignedLeases_pendingHandoffCountsTowardsReceiverLimit() {
        // Only the third worker has room while two leases are moving from sender to receiver.
        Map<String, Set<Lease>> leases = workersWithLeaseCounts("sender", 0, "receiver", 0, "other", 1);
        leases.get("sender").add(createLeaseWithHandoff("pending1", "receiver", "sender", 100L));
        leases.get("sender").add(createLeaseWithHandoff("pending2", "receiver", "sender", 200L));
        List<Lease> unassigned = createUnassignedLeases(1);
        Lease newLease = unassigned.get(0);
        stubStorageView(leases, unassigned);

        new LeaseCountBasedLeaseAssignmentDecider(inMemoryStorageView, 2, nanoTimeProvider)
                .assignExpiredOrUnassignedLeases(unassigned);

        verify(inMemoryStorageView).performLeaseAssignment(newLease, "other");
        verify(inMemoryStorageView, never()).performLeaseAssignment(any(), eq("sender"));
        verify(inMemoryStorageView, never()).performLeaseAssignment(any(), eq("receiver"));
        assertTrue(unassigned.isEmpty());
    }

    @Test
    void balanceWorkerVariance_pendingHandoffAlreadyBalancesWorkers() {
        // The handoff changes the distribution from 3, 1, 1 to 2, 2, 1. No further transfer is needed.
        Map<String, Set<Lease>> leases = workersWithLeaseCounts("sender", 2, "receiver", 1, "other", 1);
        leases.get("sender").add(createLeaseWithHandoff("pending", "receiver", "sender", 200L));
        stubStorageView(leases);

        decider.balanceWorkerVariance();

        verify(inMemoryStorageView, never()).performLeaseAssignment(any(), any());
    }

    @Test
    void balanceWorkerVariance_hasPendingHandoffLeases_avoidsStealingHandoffLeases() {
        // Setup - worker1 has 1 normal lease and 1 handoff lease, worker2 has 0
        Lease normalLease = createLease("lease1", "worker1", 100L);
        Lease handoffLease = createLeaseWithHandoff("lease2", "worker2", "worker1", 200L);

        Map<String, Set<Lease>> workerToLeasesMap = new HashMap<>();
        Set<Lease> worker1Leases = new HashSet<>();
        worker1Leases.add(normalLease);
        worker1Leases.add(handoffLease);
        workerToLeasesMap.put("worker1", worker1Leases);
        workerToLeasesMap.put("worker2", new HashSet<>());

        Set<String> workers = new HashSet<>();
        workers.add("worker1");
        workers.add("worker2");

        when(inMemoryStorageView.getWorkerToLeasesMap()).thenReturn(workerToLeasesMap);
        when(inMemoryStorageView.getActiveWorkerIdSet()).thenReturn(workers);
        when(inMemoryStorageView.getLeaseList()).thenReturn(Arrays.asList(normalLease, handoffLease));

        LeaseCountBasedLeaseAssignmentDecider decider = createDecider(workers);

        // Execute
        decider.balanceWorkerVariance();

        // Verify handoff lease is not stolen
        verify(inMemoryStorageView, never()).performLeaseAssignment(eq(handoffLease), any());
    }

    @Test
    void balanceWorkerVariance_expiredHandoffLease_treatedAsAvailable() {
        // Setup - worker1 has 2 leases (1 normal + 1 expired handoff), worker2 has 0
        Lease normalLease = createLease("lease1", "worker1", 100L);
        Lease expiredHandoffLease = mock(Lease.class);
        when(expiredHandoffLease.leaseKey()).thenReturn("lease2");
        when(expiredHandoffLease.leaseOwner()).thenReturn("worker1");
        when(expiredHandoffLease.actualOwner()).thenReturn("worker1");
        when(expiredHandoffLease.lastCounterIncrementNanos()).thenReturn(200L);
        when(expiredHandoffLease.shutdownRequested()).thenReturn(true);
        // Handoff expired - blockedOnPendingCheckpoint returns false
        when(expiredHandoffLease.blockedOnPendingCheckpoint(TimeUnit.NANOSECONDS.toMillis(CURRENT_TIME_NANOS)))
                .thenReturn(false);

        Map<String, Set<Lease>> workerToLeasesMap = new HashMap<>();
        Set<Lease> worker1Leases = new HashSet<>();
        worker1Leases.add(normalLease);
        worker1Leases.add(expiredHandoffLease);
        workerToLeasesMap.put("worker1", worker1Leases);
        workerToLeasesMap.put("worker2", new HashSet<>());

        Set<String> workers = new HashSet<>();
        workers.add("worker1");
        workers.add("worker2");

        when(inMemoryStorageView.getWorkerToLeasesMap()).thenReturn(workerToLeasesMap);
        when(inMemoryStorageView.getActiveWorkerIdSet()).thenReturn(workers);
        when(inMemoryStorageView.getLeaseList()).thenReturn(Arrays.asList(normalLease, expiredHandoffLease));

        LeaseCountBasedLeaseAssignmentDecider decider = createDecider(workers);

        // Execute
        decider.balanceWorkerVariance();

        // Verify expired handoff lease CAN be stolen for rebalancing
        verify(inMemoryStorageView).performLeaseAssignment(any(), eq("worker2"));
    }

    @Test
    void balanceWorkerVariance_maxLeasesForWorkerLimitReached_stopsRebalancing() {
        // Setup - both workers have 12 leases (above max), no rebalancing should occur
        Map<String, Set<Lease>> workerToLeasesMap = new HashMap<>();
        Set<Lease> worker1Leases = new HashSet<>();
        Set<Lease> worker2Leases = new HashSet<>();
        for (int i = 1; i <= 12; i++) {
            worker1Leases.add(createLease("lease" + i, "worker1", i * 100L));
            worker2Leases.add(createLease("lease" + (i + 12), "worker2", (i + 12) * 100L));
        }
        workerToLeasesMap.put("worker1", worker1Leases);
        workerToLeasesMap.put("worker2", worker2Leases);

        Set<String> workers = new HashSet<>();
        workers.add("worker1");
        workers.add("worker2");

        List<Lease> allLeases = new ArrayList<>();
        allLeases.addAll(worker1Leases);
        allLeases.addAll(worker2Leases);

        when(inMemoryStorageView.getWorkerToLeasesMap()).thenReturn(workerToLeasesMap);
        when(inMemoryStorageView.getActiveWorkerIdSet()).thenReturn(workers);
        when(inMemoryStorageView.getLeaseList()).thenReturn(allLeases);

        LeaseCountBasedLeaseAssignmentDecider decider = createDecider(workers);

        // Execute
        decider.balanceWorkerVariance();

        // Verify no assignments occur since both workers are at max
        verify(inMemoryStorageView, never()).performLeaseAssignment(any(), any());
    }

    @Test
    void assignExpiredOrUnassignedLeases_maxLeasesForWorkerLimitReached_stopsAssigning() {
        // Setup - single worker with 15 unassigned leases, but max limit is 10
        List<Lease> unassignedLeases = new ArrayList<>();
        for (int i = 1; i <= 15; i++) {
            unassignedLeases.add(createLease("lease" + i, null, i * 100L));
        }

        Map<String, Set<Lease>> workerToLeasesMap = new HashMap<>();
        workerToLeasesMap.put("worker1", new HashSet<>());

        when(inMemoryStorageView.getWorkerToLeasesMap()).thenReturn(workerToLeasesMap);
        when(inMemoryStorageView.getActiveWorkerIdSet()).thenReturn(Collections.singleton("worker1"));
        when(inMemoryStorageView.getLeaseList()).thenReturn(unassignedLeases);

        LeaseCountBasedLeaseAssignmentDecider decider = createDecider(Collections.singleton("worker1"));

        // Execute
        decider.assignExpiredOrUnassignedLeases(unassignedLeases);

        // Verify only MAX_LEASES_FOR_WORKER (10) assignments were made
        verify(inMemoryStorageView, times(MAX_LEASES_FOR_WORKER)).performLeaseAssignment(any(), eq("worker1"));
        assertEquals(5, unassignedLeases.size()); // 5 leases should remain unassigned
    }

    @Test
    void assignExpiredOrUnassignedLeases_deadWorkerLeasesExcludedFromCounts_deadWorkerGetsNoAssignments() {
        // Dead worker "deadWorker" owns 3 leases but is not in activeWorkerIdSet.
        // Only "worker1" and "worker2" are active. Dead worker's expired leases
        // should be reassigned only to active workers.
        Lease deadLease1 = createLease("dead1", "deadWorker", 100L);
        Lease deadLease2 = createLease("dead2", "deadWorker", 200L);
        Lease deadLease3 = createLease("dead3", "deadWorker", 300L);
        List<Lease> expiredLeases = new ArrayList<>(Arrays.asList(deadLease1, deadLease2, deadLease3));

        Map<String, Set<Lease>> workerToLeasesMap = new HashMap<>();
        Set<Lease> deadWorkerLeases = new HashSet<>(Arrays.asList(deadLease1, deadLease2, deadLease3));
        workerToLeasesMap.put("deadWorker", deadWorkerLeases);
        workerToLeasesMap.put("worker1", new HashSet<>());
        workerToLeasesMap.put("worker2", new HashSet<>());

        List<WorkerMetricStats> activeWorkerMetrics = Arrays.asList("worker1", "worker2").stream()
                .map(id -> {
                    WorkerMetricStats stats = new WorkerMetricStats();
                    stats.setWorkerId(id);
                    stats.setMetricStats(new HashMap<>());
                    return stats;
                })
                .collect(Collectors.toList());
        when(inMemoryStorageView.getWorkerToLeasesMap()).thenReturn(workerToLeasesMap);
        when(inMemoryStorageView.getAssignableWorkers()).thenReturn(activeWorkerMetrics);
        when(inMemoryStorageView.getLeaseList()).thenReturn(Arrays.asList(deadLease1, deadLease2, deadLease3));

        decider.assignExpiredOrUnassignedLeases(expiredLeases);

        // All leases assigned to active workers, none to deadWorker
        verify(inMemoryStorageView, never()).performLeaseAssignment(any(), eq("deadWorker"));
        verify(inMemoryStorageView, times(3)).performLeaseAssignment(any(), any());
        assertTrue(expiredLeases.isEmpty());
    }

    /**
     * The target counts every lease the leader is responsible for, including unassigned leases, as before segmenting.
     * worker1 holds 8 and worker2 holds 4, with 12 more leases unassigned: target = 24 / 2 = 12, so neither worker is
     * over target and nothing moves; the unassigned leases are handled by assignExpiredOrUnassignedLeases. Counting
     * only held leases would give a target of 6 and move 2 leases off worker1.
     */
    @Test
    void balanceWorkerVariance_targetIncludesUnassignedLeases() {
        stubStorageView(workersWithLeaseCounts("worker1", 8, "worker2", 4));
        when(inMemoryStorageView.getAssignableLeaseCount()).thenReturn(24L);

        decider.balanceWorkerVariance();

        verify(inMemoryStorageView, never()).performLeaseAssignment(any(), any());
    }

    @Test
    void balanceWorkerVariance_allLoadedWorkersAtTarget_emptyWorkerStealsUpToTargetMinusOne() {
        // 3 workers at target (3 leases each) and 1 new worker with 0 leases. target = ceil(9 / 4) = 3.
        // Like KCL 2.x, the new worker steals 1 lease at a time while it needs more than 1, ending at target - 1.
        Map<String, Set<Lease>> workerToLeasesMap = workersWithLeaseCounts("worker1", 3, "worker2", 3, "worker3", 3);
        workerToLeasesMap.put("newWorker", new HashSet<>());
        stubStorageView(workerToLeasesMap);

        decider.balanceWorkerVariance();

        verify(inMemoryStorageView, times(2)).performLeaseAssignment(any(), eq("newWorker"));
        verify(inMemoryStorageView, times(2)).performLeaseAssignment(any(), any());
    }

    @Test
    void balanceWorkerVariance_workerNeedsOnlyOneLease_noStealFromWorkersAtTarget() {
        // worker4 has target - 1 leases. target = ceil(11 / 4) = 3. Like KCL 2.x, it does not steal.
        Map<String, Set<Lease>> workerToLeasesMap =
                workersWithLeaseCounts("worker1", 3, "worker2", 3, "worker3", 3, "worker4", 2);
        stubStorageView(workerToLeasesMap);

        decider.balanceWorkerVariance();

        verify(inMemoryStorageView, never()).performLeaseAssignment(any(), any());
    }

    @Test
    void assignExpiredOrUnassignedLeases_allWorkersAtMaxWithSpillover_noAssignments() {
        // 2 workers already at max (10 each) and 5 unassigned leases. target = min(ceil(25 / 2), 10) = 10.
        // No worker has room, so none of the spillover leases may be assigned.
        Map<String, Set<Lease>> workerToLeasesMap = workersWithLeaseCounts("worker1", 10, "worker2", 10);
        List<Lease> unassignedLeases = createUnassignedLeases(5);
        stubStorageView(workerToLeasesMap, unassignedLeases);

        decider.assignExpiredOrUnassignedLeases(unassignedLeases);

        verify(inMemoryStorageView, never()).performLeaseAssignment(any(), any());
        assertEquals(5, unassignedLeases.size());
    }

    @Test
    void assignExpiredOrUnassignedLeases_oneWorkerAtMax_assignsOnlyToWorkerBelowMax() {
        // worker1 at max (10), worker2 at 7, 5 unassigned. target = min(ceil(22 / 2), 10) = 10.
        // Only worker2 has room, for 3 leases.
        Map<String, Set<Lease>> workerToLeasesMap = workersWithLeaseCounts("worker1", 10, "worker2", 7);
        List<Lease> unassignedLeases = createUnassignedLeases(5);
        stubStorageView(workerToLeasesMap, unassignedLeases);

        decider.assignExpiredOrUnassignedLeases(unassignedLeases);

        verify(inMemoryStorageView, never()).performLeaseAssignment(any(), eq("worker1"));
        verify(inMemoryStorageView, times(3)).performLeaseAssignment(any(), eq("worker2"));
        assertEquals(2, unassignedLeases.size());
    }

    private List<Lease> createUnassignedLeases(int count) {
        List<Lease> leases = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            leases.add(createLease("unassigned-lease" + i, null, i * 100L));
        }
        return leases;
    }

    private void stubStorageView(Map<String, Set<Lease>> workerToLeasesMap, List<Lease> unassignedLeases) {
        List<Lease> allLeases = new ArrayList<>(unassignedLeases);
        workerToLeasesMap.values().forEach(allLeases::addAll);
        when(inMemoryStorageView.getWorkerToLeasesMap()).thenReturn(workerToLeasesMap);
        when(inMemoryStorageView.getActiveWorkerIdSet()).thenReturn(new HashSet<>(workerToLeasesMap.keySet()));
        when(inMemoryStorageView.getLeaseList()).thenReturn(allLeases);
        stubAssignableWorkers(workerToLeasesMap.keySet());
    }

    private Map<String, Set<Lease>> workersWithLeaseCounts(Object... workerAndCount) {
        Map<String, Set<Lease>> workerToLeasesMap = new HashMap<>();
        for (int i = 0; i < workerAndCount.length; i += 2) {
            String worker = (String) workerAndCount[i];
            int count = (Integer) workerAndCount[i + 1];
            Set<Lease> leases = new HashSet<>();
            for (int j = 0; j < count; j++) {
                leases.add(createLease(worker + "-lease" + j, worker, 100L));
            }
            workerToLeasesMap.put(worker, leases);
        }
        return workerToLeasesMap;
    }

    private void stubStorageView(Map<String, Set<Lease>> workerToLeasesMap) {
        List<Lease> allLeases = new ArrayList<>();
        workerToLeasesMap.values().forEach(allLeases::addAll);
        when(inMemoryStorageView.getWorkerToLeasesMap()).thenReturn(workerToLeasesMap);
        when(inMemoryStorageView.getActiveWorkerIdSet()).thenReturn(new HashSet<>(workerToLeasesMap.keySet()));
        when(inMemoryStorageView.getLeaseList()).thenReturn(allLeases);
        // As for the current Leader: every lease in the table.
        when(inMemoryStorageView.getAssignableLeaseCount()).thenReturn((long) allLeases.size());
        stubAssignableWorkers(workerToLeasesMap.keySet());
    }

    private Lease createLease(String leaseKey, String owner, long lastCounterIncrement) {
        Lease lease = mock(Lease.class);
        when(lease.leaseKey()).thenReturn(leaseKey);
        when(lease.leaseOwner()).thenReturn(owner);
        when(lease.actualOwner()).thenReturn(owner);
        when(lease.lastCounterIncrementNanos()).thenReturn(lastCounterIncrement);
        when(lease.shutdownRequested()).thenReturn(false);
        when(lease.blockedOnPendingCheckpoint(TimeUnit.NANOSECONDS.toMillis(CURRENT_TIME_NANOS)))
                .thenReturn(false);
        return lease;
    }

    private Lease createLeaseWithHandoff(
            String leaseKey, String leaseOwner, String checkpointOwner, long lastCounterIncrement) {
        Lease lease = mock(Lease.class);
        when(lease.leaseKey()).thenReturn(leaseKey);
        when(lease.leaseOwner()).thenReturn(leaseOwner);
        when(lease.checkpointOwner()).thenReturn(checkpointOwner);
        when(lease.actualOwner()).thenReturn(checkpointOwner); // During handoff, checkpointOwner is actual owner
        when(lease.lastCounterIncrementNanos()).thenReturn(lastCounterIncrement);
        when(lease.shutdownRequested()).thenReturn(true);
        when(lease.blockedOnPendingCheckpoint(TimeUnit.NANOSECONDS.toMillis(CURRENT_TIME_NANOS)))
                .thenReturn(true);
        return lease;
    }
}
