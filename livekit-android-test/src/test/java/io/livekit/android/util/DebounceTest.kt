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

package io.livekit.android.util

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import org.junit.Assert.assertEquals
import org.junit.Test

@OptIn(ExperimentalCoroutinesApi::class)
class DebounceTest {

    @Test
    fun callsWithinTheWaitCollapseIntoTheLatest() = runTest {
        val calls = mutableListOf<Int>()
        val debounced = debounce<Int, Unit>(20, backgroundScope) { calls.add(it) }

        debounced(1)
        advanceTimeBy(10)
        debounced(2)
        advanceTimeBy(25)
        runCurrent()

        assertEquals(listOf(2), calls)
    }

    /**
     * The publisher offer runs through this. An offer cancelled after it started is applied
     * locally but never sent, and the peer connection then waits forever for its answer.
     */
    @Test
    fun aNewCallDoesNotCancelWorkThatHasAlreadyBegun() = runTest {
        val release = CompletableDeferred<Unit>()
        val started = mutableListOf<Int>()
        val completed = mutableListOf<Int>()
        val debounced = debounce<Int, Unit>(20, backgroundScope) {
            started.add(it)
            release.await()
            completed.add(it)
        }

        debounced(1)
        advanceTimeBy(25)
        runCurrent()
        assertEquals(listOf(1), started)

        debounced(2)
        advanceTimeBy(25)
        runCurrent()
        release.complete(Unit)
        runCurrent()

        assertEquals(listOf(1, 2), completed)
    }

    @Test
    fun cancelPendingDropsACallThatIsStillWaiting() = runTest {
        val calls = mutableListOf<Int>()
        val debounced = debounce<Int, Unit>(20, backgroundScope) { calls.add(it) }

        debounced(1)
        advanceTimeBy(10)
        debounced.cancelPending()
        advanceTimeBy(50)
        runCurrent()

        assertEquals(emptyList<Int>(), calls)
    }

    @Test
    fun cancelPendingLeavesWorkThatHasBegunAlone() = runTest {
        val release = CompletableDeferred<Unit>()
        val started = mutableListOf<Int>()
        val completed = mutableListOf<Int>()
        val debounced = debounce<Int, Unit>(20, backgroundScope) {
            started.add(it)
            release.await()
            completed.add(it)
        }

        debounced(1)
        advanceTimeBy(25)
        runCurrent()
        assertEquals(listOf(1), started)
        debounced.cancelPending()
        release.complete(Unit)
        runCurrent()

        assertEquals(listOf(1), completed)
    }

    @Test
    fun callsAfterCancelPendingRunAsUsual() = runTest {
        val calls = mutableListOf<Int>()
        val debounced = debounce<Int, Unit>(20, backgroundScope) { calls.add(it) }

        debounced(1)
        debounced.cancelPending()
        debounced(2)
        advanceTimeBy(25)
        runCurrent()

        assertEquals(listOf(2), calls)
    }
}
