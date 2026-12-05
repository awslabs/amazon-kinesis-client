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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import software.amazon.kinesis.annotations.KinesisClientInternalApi;
import software.amazon.kinesis.leases.Lease;
import software.amazon.kinesis.leases.MultiStreamLease;

import static java.util.Objects.isNull;
import static java.util.Objects.nonNull;

/**
 * Finds a lease's parent leases. A lease's own key is just {@link Lease#leaseKey()}, but here we only have the
 * child lease, and its parentShardIds holds the parents' shard IDs, not their lease keys. A parent is always in its
 * child's stream, so its lease key is built from the child lease's stream identifier and the parent's shard ID.
 * In single-stream mode the stream identifier is null, and the lease key is just the shard ID.
 */
@KinesisClientInternalApi
public final class LeaseLookupHelper {
    private final Map<String, Lease> leaseByLeaseKey = new HashMap<>();

    public LeaseLookupHelper(final List<Lease> leases) {
        for (final Lease lease : leases) {
            leaseByLeaseKey.put(lease.leaseKey(), lease);
        }
    }

    /**
     * The lease's parent leases that are still in the lease table: none, one (a split, or a merge with one parent
     * lease gone), or two (a merge).
     */
    public List<Lease> getParents(final Lease lease) {
        // The parents are in the same stream as this lease, so their lease keys use this lease's stream identifier.
        final String streamIdentifier = streamIdentifierOf(lease);
        final List<Lease> parents = new ArrayList<>(2);
        for (final String parentShardId : lease.parentShardIds()) {
            final Lease parent = leaseByLeaseKey.get(leaseKeyFor(streamIdentifier, parentShardId));
            if (nonNull(parent)) {
                parents.add(parent);
            }
        }
        return parents;
    }

    /**
     * The lease's stream identifier, or null for a single-stream lease: those aren't MultiStreamLeases, and their
     * lease key is just the shard ID.
     */
    private static String streamIdentifierOf(final Lease lease) {
        return lease instanceof MultiStreamLease ? ((MultiStreamLease) lease).streamIdentifier() : null;
    }

    /** The lease key for a shard: the stream identifier plus the shard ID, or just the shard ID if it's null. */
    private static String leaseKeyFor(final String streamIdentifier, final String shardId) {
        return isNull(streamIdentifier) ? shardId : MultiStreamLease.getLeaseKey(streamIdentifier, shardId);
    }
}
