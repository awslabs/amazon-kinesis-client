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

import software.amazon.kinesis.annotations.KinesisClientInternalApi;
import software.amazon.kinesis.leases.Lease;

/**
 * Updates which worker the LeaseAssignmentManager's in-memory view counts a lease under, for helpers that change a
 * lease's owner. The view itself stays package-private to the LeaseAssignmentManager; the helpers only see these
 * methods.
 */
@KinesisClientInternalApi
public interface LeaseOwnershipView {
    /** Removes a lease, and its throughput, from the worker it's counted under (its actualOwner). */
    void removeLeaseFromOwner(Lease lease);

    /** Adds a lease, and its throughput, to the given worker (null for unowned). */
    void addLeaseToOwner(Lease lease, String owner);
}
