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
package software.amazon.kinesis.leases;

import java.time.Duration;
import java.util.AbstractMap;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import com.google.common.base.Ticker;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import software.amazon.kinesis.common.StreamIdentifier;
import software.amazon.kinesis.leases.exceptions.InvalidStateException;
import software.amazon.kinesis.leases.exceptions.ProvisionedThroughputException;
import software.amazon.kinesis.metrics.NullMetricsFactory;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class LeaseTableSnapshotProviderTest {

    private static final Duration TTL = Duration.ofSeconds(5);
    private static final StreamIdentifier STREAM_1 = StreamIdentifier.multiStreamInstance("123456789012:stream1:1");
    private static final StreamIdentifier STREAM_2 = StreamIdentifier.multiStreamInstance("123456789012:stream2:2");

    private final AtomicLong nowNanos = new AtomicLong();
    private final Ticker ticker = new Ticker() {
        @Override
        public long read() {
            return nowNanos.get();
        }
    };

    private LeaseRefresher leaseRefresher;
    private LeaseTableSnapshotProvider provider;

    @BeforeEach
    void setup() {
        leaseRefresher = mock(LeaseRefresher.class);
    }

    @AfterEach
    void tearDown() {
        if (provider != null) {
            provider.shutdown();
        }
    }

    private LeaseTableSnapshotProvider newProvider(final boolean multiStream) {
        provider = new LeaseTableSnapshotProvider(
                leaseRefresher, multiStream, TTL, new NullMetricsFactory(), ticker, () -> nowNanos.get() / 1_000_000L);
        return provider;
    }

    private void stubScan(final List<Lease> leases) throws Exception {
        when(leaseRefresher.listLeasesParallely(any(), anyInt()))
                .thenReturn(new AbstractMap.SimpleEntry<>(leases, Collections.emptyList()));
    }

    private static MultiStreamLease lease(final StreamIdentifier stream, final String shardId) {
        final MultiStreamLease lease = new MultiStreamLease();
        lease.streamIdentifier(stream.serialize());
        lease.shardId(shardId);
        lease.leaseKey(MultiStreamLease.getLeaseKey(stream.serialize(), shardId));
        return lease;
    }

    /** Readers within the TTL share one scan; the next read after it scans again. */
    @Test
    void getLeases_reusesSnapshotWithinTtl() throws Exception {
        final List<Lease> leases = Arrays.asList(new Lease(), new Lease());
        stubScan(leases);
        newProvider(false);

        assertEquals(leases, provider.getLeases());
        nowNanos.addAndGet(TTL.minusMillis(1).toNanos());
        assertEquals(leases, provider.getLeases());
        verify(leaseRefresher, times(1)).listLeasesParallely(any(), eq(0));

        nowNanos.addAndGet(Duration.ofMillis(2).toNanos());
        provider.getLeases();
        verify(leaseRefresher, times(2)).listLeasesParallely(any(), eq(0));
    }

    @Test
    void getLeases_forStream_returnsOnlyThatStream() throws Exception {
        final MultiStreamLease s1a = lease(STREAM_1, "shardId-000000000000");
        final MultiStreamLease s1b = lease(STREAM_1, "shardId-000000000001");
        final MultiStreamLease s2 = lease(STREAM_2, "shardId-000000000000");
        stubScan(Arrays.asList(s1a, s2, s1b));
        newProvider(true);

        assertEquals(Arrays.asList(s1a, s1b), provider.getLeases(STREAM_1));
        assertEquals(Collections.singletonList(s2), provider.getLeases(STREAM_2));
        verify(leaseRefresher, times(1)).listLeasesParallely(any(), anyInt());
    }

    @Test
    void getLeases_forStream_inSingleStreamMode_throws() throws Exception {
        stubScan(Collections.emptyList());
        newProvider(false);

        assertThrows(InvalidStateException.class, () -> provider.getLeases(STREAM_1));
    }

    /** Scan failures surface as the refresher's checked exceptions, and the failure isn't cached. */
    @Test
    void getLeases_scanFails_throwsCauseAndRetriesNextTime() throws Exception {
        final List<Lease> leases = Collections.singletonList(new Lease());
        when(leaseRefresher.listLeasesParallely(any(), anyInt()))
                .thenThrow(new ProvisionedThroughputException(new RuntimeException("throttled")))
                .thenReturn(new AbstractMap.SimpleEntry<>(leases, Collections.emptyList()));
        newProvider(false);

        assertThrows(ProvisionedThroughputException.class, () -> provider.getLeases());
        assertEquals(leases, provider.getLeases());
    }

    /** A LeaseRefresher without a parallel scan is read with listLeases(). */
    @Test
    void getLeases_refresherWithoutParallelScan_usesListLeases() throws Exception {
        final List<Lease> leases = Collections.singletonList(new Lease());
        when(leaseRefresher.listLeasesParallely(any(), anyInt())).thenThrow(new UnsupportedOperationException());
        when(leaseRefresher.listLeases()).thenReturn(leases);
        newProvider(false);

        assertEquals(leases, provider.getLeases());
    }
}
