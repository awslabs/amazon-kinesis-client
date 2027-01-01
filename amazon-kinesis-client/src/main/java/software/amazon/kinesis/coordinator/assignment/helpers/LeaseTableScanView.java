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

import java.util.List;

import software.amazon.kinesis.annotations.KinesisClientInternalApi;
import software.amazon.kinesis.leases.Lease;

/**
 * The parts of the LeaseAssignmentManager's in-memory view of one lease table scan that the helpers read. The view
 * itself stays package-private to the LeaseAssignmentManager; the helpers only see these methods.
 */
@KinesisClientInternalApi
public interface LeaseTableScanView {
    /** Every lease from the lease table scan. */
    List<Lease> getLeaseList();

    /** When the lease table scan was completed, in nanoseconds from the LeaseAssignmentManager's nanoTimeProvider. */
    long getLeaseTableScanTime();

    /** How long a lease lasts without being renewed before it's expired. */
    long getLeaseDurationMillis();
}
