/*
 * Copyright 2019 Amazon.com, Inc. or its affiliates.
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
package software.amazon.kinesis.common;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.function.Supplier;

public class FutureUtils {

    public static <T> T resolveOrCancelFuture(Future<T> future, Duration timeout)
            throws ExecutionException, InterruptedException, TimeoutException {
        try {
            return future.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException te) {
            future.cancel(true);
            throw te;
        }
    }

    public static <T> T unwrappingFuture(final Supplier<CompletableFuture<T>> supplier) {
        try {
            return supplier.get().join();
        } catch (CompletionException e) {
            if (e.getCause() instanceof RuntimeException) {
                throw (RuntimeException) e.getCause();
            }
            throw e;
        }
    }

    /**
     * Applies the function to each key in parallel on the given executor, waits for every call, and returns a
     * multi-map from each value the function returned to all the keys that produced it. Every call is submitted
     * before any is joined. The map only has entries for values that occurred. If a call throws, this throws a
     * {@link CompletionException} once that call is joined, so a function that shouldn't fail the whole call needs
     * to catch its own exceptions.
     *
     * @return each value the function returned, mapped to the keys that produced it, in their original order
     */
    public static <K, V> Map<V, List<K>> groupInParallel(
            final List<K> keys, final Function<K, V> function, final Executor executor) {
        // Submit every call to the executor, so they all run in parallel.
        final List<CompletableFuture<V>> futures = new ArrayList<>(keys.size());
        for (final K key : keys) {
            futures.add(CompletableFuture.supplyAsync(() -> function.apply(key), executor));
        }

        // Join each call, and add its key under the value it returned. The future at index i is key i's.
        final Map<V, List<K>> keysByValue = new HashMap<>();
        for (int i = 0; i < keys.size(); i++) {
            keysByValue
                    .computeIfAbsent(futures.get(i).join(), value -> new ArrayList<>())
                    .add(keys.get(i));
        }

        return keysByValue;
    }
}
