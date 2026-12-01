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

import io.livekit.android.test.BaseTest
import io.livekit.android.test.util.awaitBounded
import io.livekit.android.util.TimeoutException
import io.livekit.android.util.withDeadline
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import kotlin.concurrent.thread
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

/**
 * The gate a transport's stats requests pass before the teardown disposes the transport: a request
 * is either counted before the gate closes, and the drain waits for it, or refused.
 */
@OptIn(ExperimentalCoroutinesApi::class)
class StatsRequestGateTest : BaseTest() {

    private val gate = StatsRequestGate()

    @Test
    fun acquireAfterCloseIsRefused() {
        assertTrue(gate.tryAcquire())
        gate.release()
        gate.close()

        assertFalse(gate.tryAcquire())
    }

    @Test
    fun awaitIdleWaitsForARequestCountedBeforeClose() {
        assertTrue(gate.tryAcquire())
        gate.close()

        val drain = thread(name = "drain") { runBlocking { gate.awaitIdle() } }
        drain.join(100)
        assertTrue("The drain did not wait for the request in flight.", drain.isAlive)

        gate.release()
        drain.join(5_000)
        assertFalse(drain.isAlive)
    }

    @Test
    fun drainIsBounded() = runTest {
        assertTrue(gate.tryAcquire())
        gate.close()

        val timedOut = try {
            withDeadline(50.milliseconds) { gate.awaitIdle() }
            false
        } catch (e: TimeoutException) {
            true
        }

        assertTrue(timedOut)
    }

    /**
     * The race one atomic state closes: the close and the whole drain run between a request's look
     * at the closed flag and its count. The drain has returned by then, so the request must be
     * refused.
     */
    @Test
    fun closeBetweenTheCheckAndTheCountRefusesTheRequest() {
        val drained = AtomicBoolean(false)

        val acquired = gate.tryAcquire {
            gate.close()
            runBlocking { gate.awaitIdle() }
            drained.set(true)
        }

        assertTrue(drained.get())
        assertFalse("A request was counted after the drain returned.", acquired)
        // Nothing is left counted, so a later drain does not wait either.
        runBlocking { withDeadline(1.seconds) { gate.awaitIdle() } }
    }

    /**
     * Requests racing a close on real threads: each one counted before it is released before the
     * drain returns, and none is counted once the close has returned. This pins the contract; the
     * race itself is a few instructions wide, see [closeBetweenTheCheckAndTheCountRefusesTheRequest].
     */
    @Test
    fun closeAndCountAreLinearizable() {
        val start = CountDownLatch(1)
        val stop = AtomicBoolean(false)
        val closeReturned = AtomicBoolean(false)
        val acquired = AtomicInteger(0)
        val acquiredAfterClose = AtomicInteger(0)
        val latestRelease = AtomicLong(Long.MIN_VALUE)
        val workers = List(WORKERS) { index ->
            thread(name = "stats-request-$index") {
                start.await()
                while (!stop.get()) {
                    val afterClose = closeReturned.get()
                    if (gate.tryAcquire()) {
                        acquired.incrementAndGet()
                        if (afterClose) {
                            acquiredAfterClose.incrementAndGet()
                        }
                        latestRelease.accumulateAndGet(System.nanoTime()) { a, b -> maxOf(a, b) }
                        gate.release()
                    }
                }
            }
        }

        start.countDown()
        // Requests are being counted when the close comes.
        awaitBounded(message = "A request counted") { acquired.get() > 0 }
        gate.close()
        closeReturned.set(true)
        runBlocking { withDeadline(5.seconds) { gate.awaitIdle() } }
        val drainedAt = System.nanoTime()
        // The workers keep trying for a while after the drain.
        Thread.sleep(20)
        stop.set(true)
        workers.forEach { it.join(5_000) }

        assertTrue(workers.none { it.isAlive })
        assertTrue(acquired.get() > 0)
        assertTrue("A request was released after the drain returned.", latestRelease.get() <= drainedAt)
        assertEquals(0, acquiredAfterClose.get())
    }

    private companion object {
        const val WORKERS = 4
    }
}
