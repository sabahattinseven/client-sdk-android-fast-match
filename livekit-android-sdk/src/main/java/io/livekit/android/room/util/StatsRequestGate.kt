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

package io.livekit.android.room.util

import androidx.annotation.VisibleForTesting
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.update

/**
 * Counts the stats requests whose native callback has not fired yet, and refuses new ones once
 * closed, so that a teardown can wait for every request it has to before it disposes the peer
 * connection.
 *
 * The closed flag and the count are one atomic state: a request is either counted before [close],
 * and [awaitIdle] waits for it, or refused. Safe to use from any thread.
 */
internal class StatsRequestGate {
    private data class State(val inFlight: Int = 0, val closed: Boolean = false)

    private val state = MutableStateFlow(State())

    /**
     * Counts a request that is about to be issued.
     *
     * @return false once [close] has been called; the request must then not be issued.
     */
    fun tryAcquire(): Boolean = tryAcquire(beforeCount = {})

    /**
     * [tryAcquire], running [beforeCount] after each look at the closed flag and before the count
     * that depends on it.
     */
    @VisibleForTesting
    internal fun tryAcquire(beforeCount: () -> Unit): Boolean {
        while (true) {
            val current = state.value
            if (current.closed) {
                return false
            }
            beforeCount()
            if (state.compareAndSet(current, current.copy(inFlight = current.inFlight + 1))) {
                return true
            }
        }
    }

    /**
     * Ends a request counted by [tryAcquire]. Exactly once per successful [tryAcquire]: a second
     * call would let [awaitIdle] return while a request is still in flight.
     */
    fun release() {
        state.update { it.copy(inFlight = it.inFlight - 1) }
    }

    /** Refuses every later [tryAcquire]. Idempotent. */
    fun close() {
        state.update { it.copy(closed = true) }
    }

    /**
     * Suspends until no counted request is in flight. Unbounded: callers bound it with a deadline.
     */
    suspend fun awaitIdle() {
        state.first { it.inFlight == 0 }
    }
}
