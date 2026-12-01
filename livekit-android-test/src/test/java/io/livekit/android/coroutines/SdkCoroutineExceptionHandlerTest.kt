/*
 * Copyright 2026 LiveKit, Inc.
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

package io.livekit.android.coroutines

import io.livekit.android.test.BaseTest
import io.livekit.android.util.LKLog
import io.livekit.android.util.LoggingLevel
import io.livekit.android.util.debounce
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancel
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runCurrent
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertSame
import org.junit.Assert.assertTrue
import org.junit.Test

@OptIn(ExperimentalCoroutinesApi::class)
class SdkCoroutineExceptionHandlerTest : BaseTest() {

    @Test
    fun rootFailureIsReportedNotUncaught() {
        sdkFailures.expect("T")
        val failure = IllegalStateException("boom")
        val scope = sdkCoroutineScope("T", coroutineRule.dispatcher)
        try {
            // Not inside runTest: the launch runs and fails before it returns.
            scope.launch { throw failure }

            assertEquals(listOf("T" to failure), sdkFailures.failures)
        } finally {
            scope.cancel()
        }
    }

    /**
     * The contract that keeps a failure callback from waiting for the coroutine that failed.
     */
    @Test
    fun failureCallbackRunsBeforeTheCoroutineCompletes() {
        sdkFailures.expect("T")
        var completedInCallback: Boolean? = null
        val scope = sdkCoroutineScope("T", coroutineRule.dispatcher) { context, _ ->
            completedInCallback = context[Job]?.isCompleted
        }
        try {
            val job = scope.launch { throw IllegalStateException("boom") }

            assertEquals(false, completedInCallback)
            assertTrue(job.isCompleted)
        } finally {
            scope.cancel()
        }
    }

    @Test
    fun throwingFailureCallbackIsContained() {
        sdkFailures.expect("T")
        sdkFailures.expect("T.onFailure")
        val callbackFailure = IllegalStateException("callback failed")
        val scope = sdkCoroutineScope("T", coroutineRule.dispatcher) { _, _ -> throw callbackFailure }
        try {
            scope.launch { throw IllegalStateException("boom") }

            assertEquals(listOf("T.onFailure", "T"), sdkFailures.failures.map { it.first })
            assertSame(callbackFailure, sdkFailures.failures.first().second)
        } finally {
            scope.cancel()
        }
    }

    @Test
    fun scopeKeepsRunningAfterAFailure() {
        sdkFailures.expect("T")
        val scope = sdkCoroutineScope("T", coroutineRule.dispatcher)
        try {
            scope.launch { throw IllegalStateException("boom") }
            var ran = false
            scope.launch { ran = true }

            assertTrue(ran)
            assertTrue(scope.isActive)
        } finally {
            scope.cancel()
        }
    }

    @Test
    fun debounceKeepsWorkingAfterAFailedCall() = runTest {
        sdkFailures.expect("T")
        val calls = mutableListOf<Int>()
        val scope = sdkCoroutineScope("T", coroutineRule.dispatcher)
        try {
            val debounced = debounce<Int, Unit>(20, scope) { value ->
                calls.add(value)
                check(value != 1) { "first call failed" }
            }

            for (value in 1..3) {
                debounced(value)
                advanceTimeBy(50)
                runCurrent()
            }

            assertEquals(listOf(1, 2, 3), calls)
        } finally {
            scope.cancel()
        }
    }

    /**
     * Running out of memory is not something to carry on from: it goes on to the thread's
     * uncaught exception handler unchanged, and nothing else sees it.
     */
    @Test
    fun outOfMemoryErrorGoesOnToTheThreadHandler() {
        uncaughtRule.expect(OutOfMemoryError::class)
        val failure = OutOfMemoryError("simulated")
        var callbackRan = false
        val scope = sdkCoroutineScope("T", coroutineRule.dispatcher) { _, _ -> callbackRan = true }
        try {
            scope.launch { throw failure }

            assertEquals(listOf<Throwable>(failure), uncaughtRule.uncaught)
            assertFalse(callbackRan)
            assertTrue(sdkFailures.failures.isEmpty())
        } finally {
            scope.cancel()
        }
    }

    /**
     * Apps forward LiveKit's ERROR logs to their crash reporting, through a logger that can itself
     * fail. That must neither crash the app from inside the handler nor keep the failure callback
     * (which ends an engine session) from running.
     */
    @Test
    fun throwingLoggerNeitherCrashesNorSkipsTheFailureCallback() {
        sdkFailures.expect("T")
        var callbackRan = false
        val scope = sdkCoroutineScope("T", coroutineRule.dispatcher) { _, _ -> callbackRan = true }
        try {
            withThrowingLogger {
                scope.launch { throw IllegalStateException("boom") }
            }

            assertTrue(callbackRan)
        } finally {
            scope.cancel()
        }
    }

    @Test
    fun containedFailureIsReportedAndNeverThrows() {
        sdkFailures.expect("site")
        val failure = IllegalStateException("dropped")

        withThrowingLogger {
            reportContainedFailure("site", failure) { "Dropped something." }
        }

        assertEquals(listOf("site" to failure), sdkFailures.failures)
    }

    private fun withThrowingLogger(block: () -> Unit) {
        val previousLogger = LKLog.logger
        val previousLevel = LKLog.loggingLevel
        LKLog.logger = object : LKLog.Logger {
            override fun log(priority: LoggingLevel, t: Throwable?, message: String) {
                throw IllegalStateException("The app's logger failed.")
            }
        }
        LKLog.loggingLevel = LoggingLevel.VERBOSE
        try {
            block()
        } finally {
            LKLog.logger = previousLogger
            LKLog.loggingLevel = previousLevel
        }
    }
}
