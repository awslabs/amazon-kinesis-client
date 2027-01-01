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
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.ExpectedException;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.runners.MockitoJUnitRunner;

import static org.hamcrest.CoreMatchers.instanceOf;
import static org.junit.Assert.assertEquals;
import static org.mockito.Matchers.any;
import static org.mockito.Matchers.anyLong;
import static org.mockito.Matchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith(MockitoJUnitRunner.class)
public class FutureUtilsTest {

    @Mock
    private Future<String> future;

    @Rule
    public ExpectedException expectedException = ExpectedException.none();

    @Test
    public void testTimeoutExceptionCancelsFuture() throws Exception {
        expectedException.expect(TimeoutException.class);

        when(future.get(anyLong(), any())).thenThrow(new TimeoutException("Timeout"));

        try {
            FutureUtils.resolveOrCancelFuture(future, Duration.ofSeconds(1));
        } finally {
            verify(future).cancel(eq(true));
        }
    }

    /**
     * groupInParallel returns a multi-map from each value the function returned to the keys that produced it, with
     * the keys in their original order.
     */
    @Test
    public void groupInParallel_groupsKeysByValueInInputOrder() {
        final Map<Boolean, List<Integer>> keysByValue =
                FutureUtils.groupInParallel(Arrays.asList(1, 2, 3, 4, 5, 6), key -> key % 2 == 0, Runnable::run);

        final Map<Boolean, List<Integer>> expected = new HashMap<>();
        expected.put(false, Arrays.asList(1, 3, 5));
        expected.put(true, Arrays.asList(2, 4, 6));
        assertEquals(expected, keysByValue);
    }

    /** With no keys, nothing is called and the map is empty. */
    @Test
    public void groupInParallel_emptyKeys_emptyMap() {
        assertEquals(
                Collections.emptyMap(),
                FutureUtils.groupInParallel(Collections.<Integer>emptyList(), key -> true, Runnable::run));
    }

    /**
     * Every call is submitted before any is joined, so they run at the same time: each call waits until all of them
     * have started. If the calls ran one at a time, each of the first three would wait out its timeout and return
     * false, because the calls after it haven't started yet.
     */
    @Test(timeout = 10_000)
    public void groupInParallel_runsCallsInParallel() {
        // 1. A latch that reaches 0 once all four calls have started, and a thread for each call, so all four can run
        //    at once.
        final int calls = 4;
        final CountDownLatch allStarted = new CountDownLatch(calls);
        final ExecutorService executor = Executors.newFixedThreadPool(calls);
        try {
            // 2. Each call counts the latch down, then waits up to 2 seconds for the other calls to count it down too.
            //    await returns true if the count reached 0 in time, and false if it timed out.
            final Map<Boolean, List<Integer>> keysByAllStarted = FutureUtils.groupInParallel(
                    Arrays.asList(1, 2, 3, 4),
                    key -> {
                        allStarted.countDown();
                        try {
                            return allStarted.await(2, TimeUnit.SECONDS);
                        } catch (final InterruptedException e) {
                            Thread.currentThread().interrupt();
                            return false;
                        }
                    },
                    executor);

            // 3. Every call saw all four start, so they ran in parallel. Run one at a time, calls 1 to 3 would each
            //    time out and return false, and only call 4 would return true: {false=[1, 2, 3], true=[4]}.
            assertEquals(Collections.singletonMap(true, Arrays.asList(1, 2, 3, 4)), keysByAllStarted);
        } finally {
            // 4. Stop the pool's threads, whether or not the test passed.
            executor.shutdownNow();
        }
    }

    /** A call that throws makes groupInParallel throw a CompletionException, with the call's exception as cause. */
    @Test
    public void groupInParallel_functionThrows_throwsCompletionException() {
        expectedException.expect(CompletionException.class);
        expectedException.expectCause(instanceOf(IllegalStateException.class));

        FutureUtils.groupInParallel(
                Arrays.asList(1, 2),
                key -> {
                    throw new IllegalStateException("call failed");
                },
                Runnable::run);
    }
}
