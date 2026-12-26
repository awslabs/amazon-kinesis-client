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

import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import software.amazon.kinesis.annotations.KinesisClientInternalApi;
import software.amazon.kinesis.leases.Lease;
import software.amazon.kinesis.worker.metricstats.WorkerMetricStats;

/**
 * A lease assignment decider that distributes leases based on lease count balancing.
 * This implementation ensures fair distribution of leases across workers by:
 * <ul>
 *   <li>Assigning expired/unassigned leases to workers with the fewest current leases</li>
 *   <li>Balancing lease distribution to minimize variance between workers</li>
 *   <li>Respecting the maximum lease limit per worker</li>
 * </ul>
 */
@Slf4j
@KinesisClientInternalApi
@RequiredArgsConstructor
public final class LeaseCountBasedLeaseAssignmentDecider implements LeaseAssignmentDecider {

    private final LeaseAssignmentManager.InMemoryStorageView inMemoryStorageView;
    private final int maxLeasesForWorker;
    private final Supplier<Long> nanoTimeProvider;

    /**
     * Assigns expired or unassigned leases to workers with the fewest current leases.
     * Leases are sorted by lastCounterIncrementNanos to ensure consistent assignment order.
     *
     * @param expiredOrUnAssignedLeases list of leases that need to be assigned to workers
     */
    @Override
    public void assignExpiredOrUnassignedLeases(final List<Lease> expiredOrUnAssignedLeases) {
        if (expiredOrUnAssignedLeases.isEmpty()
                || inMemoryStorageView.getAssignableWorkers().isEmpty()) {
            return;
        }

        expiredOrUnAssignedLeases.sort(Comparator.comparingLong(Lease::lastCounterIncrementNanos));

        final long currentTimeMillis = TimeUnit.NANOSECONDS.toMillis(nanoTimeProvider.get());
        final List<WorkerLeaseCount> sortedWorkers = getSortedWorkerLeaseCounts(currentTimeMillis);

        // Only the current leader should be assigning unassigned leases. In this case, the totalLeases will be
        // all the leases regardless of each lease's owner.
        final int target =
                calculateTargetLeaseCount(inMemoryStorageView.getLeaseList().size());

        log.info(
                "Lease count balancing: {} total leases, {} workers, target {} leases per worker",
                inMemoryStorageView.getLeaseList().size(),
                inMemoryStorageView.getAssignableWorkers().size(),
                target);

        final Set<Lease> assignedLeases = new HashSet<>();
        int workerIndex = 0;

        for (final Lease lease : expiredOrUnAssignedLeases) {
            // A worker below target may still be at capacity until it finishes checkpointing.
            while (workerIndex < sortedWorkers.size()
                    && !sortedWorkers.get(workerIndex).canReceive(target)) {
                workerIndex++;
            }
            if (workerIndex >= sortedWorkers.size()) {
                break;
            }
            final WorkerLeaseCount worker = sortedWorkers.get(workerIndex);
            assignLease(lease, worker.workerId);
            assignedLeases.add(lease);
            worker.projected++;
        }

        expiredOrUnAssignedLeases.removeAll(assignedLeases);
    }

    /**
     * Balances lease distribution across workers to minimize variance.
     * Avoids stealing leases that are pending handoff to prevent disruption.
     */
    @Override
    public void balanceWorkerVariance() {
        if (inMemoryStorageView.getAssignableWorkers().isEmpty()) {
            return;
        }
        final long currentTimeMillis = TimeUnit.NANOSECONDS.toMillis(nanoTimeProvider.get());
        final List<WorkerLeaseCount> sortedWorkers = getSortedWorkerLeaseCounts(currentTimeMillis);

        // The target comes from the leases this leader is responsible for (getAssignableLeaseCount). For the current
        // Leader, and with segmenting off, that is every lease in the table, including unassigned leases and leases on
        // expired workers, as before segmenting. For the DeployingLeader it is only the leases its own workers hold.
        // For example, with 3 workers on the primary version holding 150 leases and 2 workers on the deploying
        // version holding 50, the DeployingLeader balances its 2 workers towards 25 leases each.
        final int totalLeases = (int) inMemoryStorageView.getAssignableLeaseCount();
        final Map<String, List<Lease>> availableLeasesByWorker = computeAvailableLeases(currentTimeMillis);
        final int target = calculateTargetLeaseCount(totalLeases);

        // Two pointers: left (underloaded) and right (overloaded)
        int left = 0;
        int right = sortedWorkers.size() - 1;

        while (left < right) {
            final WorkerLeaseCount underloaded = sortedWorkers.get(left);
            final WorkerLeaseCount overloaded = sortedWorkers.get(right);

            final int needed = target - underloaded.projected;
            final int excess = overloaded.projected - target;

            if (!underloaded.canReceive(target) || (needed == 1 && excess <= 0)) {
                left++;
                continue;
            }
            // KCL 2.x DynamoDBLeaseTaker rule: steal 1 if we need > 1 and the most loaded worker has target leases.
            if (excess < 0) {
                right--;
                continue;
            }

            // Find available lease from overloaded worker. These are leases not pending handoffs
            final List<Lease> availableLeases = availableLeasesByWorker.get(overloaded.workerId);
            final Lease leaseToSteal =
                    (availableLeases != null && !availableLeases.isEmpty()) ? availableLeases.remove(0) : null;

            if (leaseToSteal != null) {
                assignLease(leaseToSteal, underloaded.workerId);
                underloaded.projected++;
                overloaded.projected--;
            } else {
                right--;
            }
        }
    }

    /**
     * Calculates the target number of leases each worker should have.
     *
     * @return target lease count per worker, capped by maxLeasesForWorker
     */
    private int calculateTargetLeaseCount(final int totalLeases) {
        final int totalWorkers = inMemoryStorageView.getAssignableWorkers().size();
        int target;
        int leaseSpillover = 0;
        if (totalWorkers >= totalLeases) {
            // If we have n leases and n or more workers, each worker can have up to 1 lease
            target = 1;
        } else {
            // More leases than workers: target = ceil(totalLeases / totalWorkers)
            // This ensures even distribution with remainder leases going to some workers
            target = totalLeases / totalWorkers + (totalLeases % totalWorkers == 0 ? 0 : 1);

            // Spill over is the number of leases this worker should have claimed, but did not because it would
            // exceed the max allowed for this worker.
            leaseSpillover = Math.max(0, target - maxLeasesForWorker);
            if (target > maxLeasesForWorker) {
                log.warn(
                        "Target is {} leases and maxLeasesForWorker is {}. Resetting target to {},"
                                + " lease spillover is {}. Note that some shards may not be processed if no other "
                                + "workers are able to pick them up.",
                        target,
                        maxLeasesForWorker,
                        maxLeasesForWorker,
                        leaseSpillover);
                target = maxLeasesForWorker;
            }
        }
        return target;
    }

    @RequiredArgsConstructor
    private class WorkerLeaseCount {
        private final String workerId;
        private int projected;
        private int pendingOutgoing;

        boolean canReceive(final int target) {
            return projected < target && projected + pendingOutgoing < maxLeasesForWorker;
        }
    }

    /**
     * Balance by the count after handoff, but keep the sender's slot occupied until it finishes checkpointing.
     */
    private List<WorkerLeaseCount> getSortedWorkerLeaseCounts(final long currentTimeMillis) {
        final Map<String, WorkerLeaseCount> counts = new HashMap<>();
        for (final WorkerMetricStats worker : inMemoryStorageView.getAssignableWorkers()) {
            counts.put(worker.getWorkerId(), new WorkerLeaseCount(worker.getWorkerId()));
        }

        // The map includes assignments made earlier in this run. Pending handoffs are keyed by checkpoint owner.
        for (final Map.Entry<String, Set<Lease>> entry :
                inMemoryStorageView.getWorkerToLeasesMap().entrySet()) {
            final WorkerLeaseCount owner = counts.get(entry.getKey());
            for (final Lease lease : entry.getValue()) {
                if (lease.blockedOnPendingCheckpoint(currentTimeMillis)) {
                    if (owner != null) {
                        owner.pendingOutgoing++;
                    }
                    final WorkerLeaseCount receiver = counts.get(lease.leaseOwner());
                    if (receiver != null) {
                        receiver.projected++;
                    }
                } else if (owner != null) {
                    owner.projected++;
                }
            }
        }
        return counts.values().stream()
                .sorted(Comparator.comparingInt(worker -> worker.projected))
                .collect(Collectors.toList());
    }

    /**
     * Computes available leases that can be safely transferred (not pending handoff).
     * Uses workerToLeasesMap for real-time view of assignments.
     *
     * @return map of worker ID to list of available leases
     */
    private Map<String, List<Lease>> computeAvailableLeases(final long currentTimeMillis) {
        final Map<String, List<Lease>> availableLeases = new HashMap<>();
        // Workers on the other version are excluded; see LeaseAssignmentManager.InMemoryStorageView
        // leaseTakingCandidates.
        final Set<String> workersWithAvailableLeases = inMemoryStorageView.getLeaseTakingCandidates().stream()
                .map(WorkerMetricStats::getWorkerId)
                .collect(Collectors.toSet());

        for (final Map.Entry<String, Set<Lease>> entry :
                inMemoryStorageView.getWorkerToLeasesMap().entrySet()) {
            final String workerId = entry.getKey();
            if (!workersWithAvailableLeases.contains(workerId)) {
                continue;
            }
            final List<Lease> workerAvailableLeases = entry.getValue().stream()
                    .filter(lease -> !lease.blockedOnPendingCheckpoint(currentTimeMillis))
                    .collect(Collectors.toList());

            if (!workerAvailableLeases.isEmpty()) {
                availableLeases.put(workerId, workerAvailableLeases);
            }
        }

        return availableLeases;
    }

    private void assignLease(final Lease lease, final String workerId) {
        log.debug("Assigning lease {} to worker {}", lease.leaseKey(), workerId);
        inMemoryStorageView.performLeaseAssignment(lease, workerId);
    }
}
