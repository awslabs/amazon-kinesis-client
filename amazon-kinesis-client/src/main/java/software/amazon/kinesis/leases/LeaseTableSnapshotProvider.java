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
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Ticker;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import com.google.common.util.concurrent.UncheckedExecutionException;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import software.amazon.awssdk.services.cloudwatch.model.StandardUnit;
import software.amazon.kinesis.annotations.KinesisClientInternalApi;
import software.amazon.kinesis.common.StreamIdentifier;
import software.amazon.kinesis.leases.exceptions.DependencyException;
import software.amazon.kinesis.leases.exceptions.InvalidStateException;
import software.amazon.kinesis.leases.exceptions.ProvisionedThroughputException;
import software.amazon.kinesis.metrics.MetricsFactory;
import software.amazon.kinesis.metrics.MetricsLevel;
import software.amazon.kinesis.metrics.MetricsScope;
import software.amazon.kinesis.metrics.MetricsUtil;

/**
 * A short-lived, shared snapshot of the whole lease table.
 *
 * <p>Several shard sync paths read the full lease table: the periodic shard sync audit, each per-stream shard sync,
 * and the leader's stream sync. In multi-stream mode a per-stream read is a Scan with a filter, which DynamoDB charges
 * as a read of the whole table, so one leader run that syncs N streams cost N + 1 full scans. This class scans the
 * table once (in parallel segments) and serves every reader from that result until it is older than the TTL.</p>
 *
 * <p>The snapshot can be up to the TTL old. Callers must only use it where a slightly stale view is safe, as with a
 * scan that was in flight when the table changed.</p>
 *
 * <p>Thread safe. Concurrent readers of an expired snapshot wait for a single reload.</p>
 */
@Slf4j
@KinesisClientInternalApi
public class LeaseTableSnapshotProvider {

    /** How long a snapshot is reused before the table is scanned again. */
    public static final Duration DEFAULT_TTL = Duration.ofSeconds(5);

    private static final String METRIC_OPERATION = "LeaseTableSnapshotProvider";
    private static final String CACHE_KEY = "leases";
    private static final long SHUTDOWN_TIMEOUT_SECONDS = 30;

    private final LeaseRefresher leaseRefresher;
    private final boolean isMultiStreamMode;
    private final MetricsFactory metricsFactory;
    private final LongSupplier clockMillis;
    private final ExecutorService scanExecutorService;
    private final LoadingCache<String, Snapshot> cache;

    private static final class Snapshot {
        private final List<Lease> leases;
        private final long createdAtMillis;

        private Snapshot(final List<Lease> leases, final long createdAtMillis) {
            this.leases = Collections.unmodifiableList(leases);
            this.createdAtMillis = createdAtMillis;
        }
    }

    public LeaseTableSnapshotProvider(
            @NonNull final LeaseRefresher leaseRefresher,
            final boolean isMultiStreamMode,
            @NonNull final Duration ttl,
            @NonNull final MetricsFactory metricsFactory) {
        this(leaseRefresher, isMultiStreamMode, ttl, metricsFactory, Ticker.systemTicker(), System::currentTimeMillis);
    }

    @VisibleForTesting
    LeaseTableSnapshotProvider(
            @NonNull final LeaseRefresher leaseRefresher,
            final boolean isMultiStreamMode,
            @NonNull final Duration ttl,
            @NonNull final MetricsFactory metricsFactory,
            @NonNull final Ticker ticker,
            @NonNull final LongSupplier clockMillis) {
        this.leaseRefresher = leaseRefresher;
        this.isMultiStreamMode = isMultiStreamMode;
        this.metricsFactory = metricsFactory;
        this.clockMillis = clockMillis;
        this.scanExecutorService = Executors.newCachedThreadPool(new ThreadFactoryBuilder()
                .setNameFormat("LeaseTableSnapshotScan-%04d")
                .setDaemon(true)
                .build());
        this.cache = CacheBuilder.newBuilder()
                .expireAfterWrite(ttl.toMillis(), TimeUnit.MILLISECONDS)
                .ticker(ticker)
                .build(new CacheLoader<String, Snapshot>() {
                    @Override
                    public Snapshot load(final String key) throws Exception {
                        return scan();
                    }
                });
    }

    /**
     * @return every lease in the table, from a snapshot at most the TTL old. The list is unmodifiable.
     */
    public List<Lease> getLeases() throws DependencyException, InvalidStateException, ProvisionedThroughputException {
        final Snapshot snapshot = getSnapshot();
        final MetricsScope scope = MetricsUtil.createMetricsWithOperation(metricsFactory, METRIC_OPERATION);
        try {
            scope.addData(
                    "SnapshotAge",
                    clockMillis.getAsLong() - snapshot.createdAtMillis,
                    StandardUnit.MILLISECONDS,
                    MetricsLevel.DETAILED);
        } finally {
            MetricsUtil.endScope(scope);
        }
        return snapshot.leases;
    }

    /**
     * @return the leases of one stream, from a snapshot at most the TTL old
     * @throws InvalidStateException in single-stream mode, where leases carry no stream identifier
     */
    public List<Lease> getLeases(@NonNull final StreamIdentifier streamIdentifier)
            throws DependencyException, InvalidStateException, ProvisionedThroughputException {
        if (!isMultiStreamMode) {
            throw new InvalidStateException("Leases can only be listed per stream in multi-stream mode");
        }
        final String serialized = streamIdentifier.serialize();
        return getLeases().stream()
                .filter(lease -> lease instanceof MultiStreamLease
                        && serialized.equals(((MultiStreamLease) lease).streamIdentifier()))
                .collect(Collectors.toList());
    }

    /** Stops the scan threads. */
    public void shutdown() {
        scanExecutorService.shutdown();
        try {
            if (!scanExecutorService.awaitTermination(SHUTDOWN_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                scanExecutorService.shutdownNow();
            }
        } catch (final InterruptedException e) {
            scanExecutorService.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    private Snapshot getSnapshot() throws DependencyException, InvalidStateException, ProvisionedThroughputException {
        try {
            return cache.get(CACHE_KEY);
        } catch (final ExecutionException | UncheckedExecutionException e) {
            final Throwable cause = e.getCause() != null ? e.getCause() : e;
            if (cause instanceof DependencyException) {
                throw (DependencyException) cause;
            }
            if (cause instanceof InvalidStateException) {
                throw (InvalidStateException) cause;
            }
            if (cause instanceof ProvisionedThroughputException) {
                throw (ProvisionedThroughputException) cause;
            }
            throw new DependencyException(cause);
        }
    }

    private Snapshot scan() throws DependencyException, InvalidStateException, ProvisionedThroughputException {
        final MetricsScope scope = MetricsUtil.createMetricsWithOperation(metricsFactory, METRIC_OPERATION);
        final long startMillis = System.currentTimeMillis();
        boolean success = false;
        try {
            final List<Lease> leases = listAllLeases();
            success = true;
            return new Snapshot(leases, clockMillis.getAsLong());
        } finally {
            MetricsUtil.addSuccessAndLatency(scope, "Scan", success, startMillis, MetricsLevel.SUMMARY);
            MetricsUtil.endScope(scope);
        }
    }

    private List<Lease> listAllLeases()
            throws DependencyException, InvalidStateException, ProvisionedThroughputException {
        final Map.Entry<List<Lease>, List<String>> result;
        try {
            // 0: let the refresher choose the number of scan segments from the table size.
            result = leaseRefresher.listLeasesParallely(scanExecutorService, 0);
        } catch (final UnsupportedOperationException e) {
            // A custom LeaseRefresher without a parallel scan.
            return leaseRefresher.listLeases();
        }
        if (!result.getValue().isEmpty()) {
            log.warn("Lease table snapshot skipped leases that failed to deserialize: {}", result.getValue());
        }
        return result.getKey();
    }
}
