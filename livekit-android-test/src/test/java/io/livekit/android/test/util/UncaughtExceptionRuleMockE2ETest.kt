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

package io.livekit.android.test.util

import io.livekit.android.test.MockE2ETest
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch
import org.junit.Assert.assertEquals
import org.junit.Test
import kotlin.concurrent.thread

/**
 * The rule [MockE2ETest] inherits also sees what goes uncaught inside the Robolectric sandbox.
 */
@OptIn(ExperimentalCoroutinesApi::class)
class UncaughtExceptionRuleMockE2ETest : MockE2ETest() {

    @Test
    fun uncaughtExceptionsOnTheTestThreadAndHelperThreadsAreRecorded() {
        uncaughtRule.expect(IllegalStateException::class, count = 2)
        val scope = CoroutineScope(coroutineRule.dispatcher + SupervisorJob())
        try {
            // Not inside runTest: nothing queues the launch, it fails before it returns.
            scope.launch { throw IllegalStateException("escaped") }
            thread(name = "helper") { throw IllegalStateException("helper failed") }.join()

            assertEquals(listOf("escaped", "helper failed"), uncaughtRule.uncaught.map { it.message })
        } finally {
            scope.cancel()
        }
    }
}
