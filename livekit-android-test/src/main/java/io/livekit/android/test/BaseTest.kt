/*
 * Copyright 2023-2026 LiveKit, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.livekit.android.test

import com.google.common.util.concurrent.MoreExecutors
import io.livekit.android.test.coroutines.TestCoroutineRule
import io.livekit.android.test.util.LoggingRule
import io.livekit.android.test.util.SdkCoroutineFailureRule
import io.livekit.android.test.util.UncaughtExceptionRule
import io.livekit.android.webrtc.peerconnection.overrideExecutorAndDispatcher
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.runTest
import org.junit.Before
import org.junit.Rule
import org.junit.rules.Timeout
import org.mockito.junit.MockitoJUnit

@OptIn(ExperimentalCoroutinesApi::class)
abstract class BaseTest {
    /**
     * Fails the test when an exception goes uncaught on any thread while it runs. The outermost
     * rule, so the other rules and `@After` methods run inside it.
     */
    @get:Rule(order = Int.MIN_VALUE)
    val uncaughtRule = UncaughtExceptionRule()

    /**
     * Fails the test when an SDK coroutine failed, or the SDK dropped work it could not do, while it
     * runs: the SDK only logs those. Right inside [uncaughtRule], so the other rules and `@After`
     * methods run inside it.
     */
    @get:Rule(order = Int.MIN_VALUE + 1)
    val sdkFailures = SdkCoroutineFailureRule()

    // Uncomment to enable logging in tests.
    @get:Rule
    var loggingRule = LoggingRule()

    @get:Rule
    var mockitoRule = MockitoJUnit.rule()

    @get:Rule
    var coroutineRule = TestCoroutineRule()

    @get:Rule
    var globalTimeout: Timeout = Timeout.seconds(60)

    @Before
    fun setupRTCThread() {
        overrideExecutorAndDispatcher(
            executorService = MoreExecutors.newDirectExecutorService(),
            dispatcher = coroutineRule.dispatcher,
        )
    }

    fun runTest(dispatchTimeoutMs: Long = 30_000L, testBody: suspend TestScope.() -> Unit) =
        coroutineRule.scope.runTest(
            dispatchTimeoutMs = dispatchTimeoutMs,
            testBody = testBody
        )
}
