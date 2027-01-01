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
import java.util.HashSet;
import java.util.List;

import org.junit.jupiter.api.Test;
import software.amazon.kinesis.leases.Lease;
import software.amazon.kinesis.leases.MultiStreamLease;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LeaseLookupHelperTest {
    private static final String STREAM_A = "123456789012:streamA:1700000000";
    private static final String STREAM_B = "123456789012:streamB:1700000000";

    /** A child of a split has one parent, which is returned. */
    @Test
    void getParents_splitChild_returnsItsParent() {
        final Lease parent = lease("shardId-0");
        final Lease child = lease("shardId-1", "shardId-0");

        final List<Lease> parents = new LeaseLookupHelper(Arrays.asList(parent, child)).getParents(child);

        assertEquals(Collections.singletonList(parent), parents);
    }

    /** A child of a merge has two parents, and both are returned. */
    @Test
    void getParents_mergeChild_returnsBothParents() {
        final Lease parent0 = lease("shardId-0");
        final Lease parent1 = lease("shardId-1");
        final Lease child = lease("shardId-2", "shardId-0", "shardId-1");

        final List<Lease> parents = new LeaseLookupHelper(Arrays.asList(parent0, parent1, child)).getParents(child);

        assertEquals(new HashSet<>(Arrays.asList(parent0, parent1)), new HashSet<>(parents));
        assertEquals(2, parents.size());
    }

    /** A parent whose lease is no longer in the lease table is left out, rather than returned as null. */
    @Test
    void getParents_parentDeleted_leftOut() {
        final Lease parent1 = lease("shardId-1");
        final Lease child = lease("shardId-2", "shardId-0", "shardId-1");

        final List<Lease> parents = new LeaseLookupHelper(Arrays.asList(parent1, child)).getParents(child);

        assertEquals(Collections.singletonList(parent1), parents);
    }

    /** A lease with no parent shards has no parents. */
    @Test
    void getParents_noParents_returnsEmpty() {
        final Lease lease = lease("shardId-0");

        final List<Lease> parents = new LeaseLookupHelper(Collections.singletonList(lease)).getParents(lease);

        assertTrue(parents.isEmpty());
    }

    /**
     * In multi-stream mode, a parent's lease key is built from the child lease's stream identifier and the parent's
     * shard ID, so the parent in the child's stream is found.
     */
    @Test
    void getParents_multiStream_returnsParentInChildsStream() {
        final Lease parent = multiStreamLease(STREAM_A, "shardId-0");
        final Lease child = multiStreamLease(STREAM_A, "shardId-1", "shardId-0");

        final List<Lease> parents = new LeaseLookupHelper(Arrays.asList(parent, child)).getParents(child);

        assertEquals(Collections.singletonList(parent), parents);
    }

    /**
     * A parent is always in its child's stream, so a lease with the same shard ID in another stream isn't returned:
     * parentShardIds holds only shard IDs, and the same shard ID can exist in more than one stream.
     */
    @Test
    void getParents_multiStream_looksInChildsStreamOnly() {
        final Lease parentInChildsStream = multiStreamLease(STREAM_A, "shardId-0");
        final Lease sameShardIdInOtherStream = multiStreamLease(STREAM_B, "shardId-0");
        final Lease child = multiStreamLease(STREAM_A, "shardId-1", "shardId-0");

        final List<Lease> parents = new LeaseLookupHelper(
                        Arrays.asList(parentInChildsStream, sameShardIdInOtherStream, child))
                .getParents(child);

        assertEquals(1, parents.size());
        assertSame(parentInChildsStream, parents.get(0));
    }

    /** The returned parents are the lease objects that were indexed, not copies. */
    @Test
    void getParents_returnsIndexedLeaseObjects() {
        final Lease parent = lease("shardId-0");
        final Lease child = lease("shardId-1", "shardId-0");

        final List<Lease> parents = new LeaseLookupHelper(Arrays.asList(parent, child)).getParents(child);

        assertSame(parent, parents.get(0));
    }

    /** A single-stream lease: its lease key is its shard ID. */
    private static Lease lease(final String shardId, final String... parentShardIds) {
        final Lease lease = new Lease();
        lease.leaseKey(shardId);
        lease.parentShardIds(Arrays.asList(parentShardIds));
        return lease;
    }

    /** A multi-stream lease: its lease key is the stream identifier plus the shard ID. */
    private static MultiStreamLease multiStreamLease(
            final String streamIdentifier, final String shardId, final String... parentShardIds) {
        final MultiStreamLease lease = new MultiStreamLease();
        lease.streamIdentifier(streamIdentifier);
        lease.shardId(shardId);
        lease.leaseKey(MultiStreamLease.getLeaseKey(streamIdentifier, shardId));
        lease.parentShardIds(Arrays.asList(parentShardIds));
        return lease;
    }
}
