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

package io.livekit.android.room

import android.Manifest
import android.app.Application
import io.livekit.android.ConnectOptions
import io.livekit.android.events.DisconnectReason
import io.livekit.android.events.RoomEvent
import io.livekit.android.test.MockE2ETest
import io.livekit.android.test.events.EventCollector
import io.livekit.android.test.mock.TestData
import io.livekit.android.test.mock.room.track.createMockLocalAudioTrack
import io.livekit.android.util.flow
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.async
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.takeWhile
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.runCurrent
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import org.robolectric.Shadows
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference
import kotlin.concurrent.thread

/**
 * A connect() that does not complete rolls the room back before it throws: the room is DISCONNECTED,
 * the session it may have opened is closed (with a Leave once the server admitted the participant) and
 * one Disconnected is posted. A session that the server or the engine ends during the connection fails
 * it with a ConnectException carrying the reason, not with a cancellation the caller did not cause.
 */
@ExperimentalCoroutinesApi
@RunWith(RobolectricTestRunner::class)
class ConnectRollbackMockE2ETest : MockE2ETest() {

    private fun List<RoomEvent>.disconnectReasons() = filterIsInstance<RoomEvent.Disconnected>().map { it.reason }

    /**
     * Starts a connect that publishes the microphone, and leaves it waiting for the server to confirm
     * that publish: its join is done and its session open, but connect() has not returned.
     *
     * @return what connect() throws, or null once it returns.
     */
    private suspend fun TestScope.connectWaitingForItsMicrophone(): Deferred<Throwable?> {
        Shadows.shadowOf(context as Application).grantPermissions(Manifest.permission.RECORD_AUDIO)
        // Never confirmed: the microphone publish stays in flight.
        wsFactory.registerSignalRequestHandler { it.hasAddTrack() }
        val outcome = async {
            runCatching { room.connect(TestData.EXAMPLE_URL, "token", ConnectOptions(audio = true)) }.exceptionOrNull()
        }
        prepareSignal()
        runCurrent()
        assertFalse("The join did not open the session.", component.rtcEngine().isClosed)
        assertTrue("connect() is not waiting for its publish.", outcome.isActive)
        return outcome
    }

    /**
     * Waits, for a second at most, until [thread] waits or has ended. A synchronization aid for hooks
     * that run inside SDK work: it never fails.
     */
    private fun awaitWaitingOrEnded(thread: Thread) {
        val settled = setOf(Thread.State.WAITING, Thread.State.TIMED_WAITING, Thread.State.TERMINATED)
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1)
        while (thread.state !in settled && System.nanoTime() - deadline < 0) {
            Thread.sleep(1)
        }
    }

    /** A join response the room cannot apply: it names no local participant. */
    private val joinWithoutParticipant = with(TestData.JOIN.toBuilder()) {
        join = join.toBuilder().clearParticipant().build()
        build()
    }

    /**
     * A connect cancelled before its join response arrived leaves nothing behind: not the CONNECTING
     * state that refused every later connect, nor the signal connection. Like every connect that fails,
     * or whose caller is cancelled, it reports JOIN_FAILURE: apps that own a failed connect in its catch
     * ignore that reason while the connect is in flight.
     */
    @Test
    fun cancelledConnectResetsTheRoom() = runTest {
        val collector = EventCollector(room.events, coroutineRule.scope)
        val job = coroutineRule.scope.launch { room.connect(TestData.EXAMPLE_URL, "token") }
        room::state.flow.takeWhile { it != Room.State.CONNECTING }.collect()
        val abandonedSocket = wsFactory.ws

        job.cancelAndJoin()

        assertEquals(Room.State.DISCONNECTED, room.state)
        assertTrue(abandonedSocket.isClosed)
        assertEquals(listOf(DisconnectReason.JOIN_FAILURE), collector.stopCollecting().disconnectReasons())
        val engine = component.rtcEngine()
        assertEquals(ConnectionState.DISCONNECTED, engine.connectionState)
        assertFalse(engine.client.isConnected)

        connect()
        assertEquals(Room.State.CONNECTED, room.state)
    }

    /**
     * A connect cancelled after its join opened the session, while it publishes, closes that session and
     * tells the server, instead of leaving it to bring the room to CONNECTED behind the caller's back.
     */
    @Test
    fun cancelledConnectAfterTheJoinLeavesAndClosesTheSession() = runTest {
        val collector = EventCollector(room.events, coroutineRule.scope)
        val outcome = connectWaitingForItsMicrophone()
        val engine = component.rtcEngine()
        val socket = wsFactory.ws

        outcome.cancelAndJoin()

        assertEquals(Room.State.DISCONNECTED, room.state)
        assertTrue("No Leave was sent.", socket.sentSignalRequests().any { it.hasLeave() })
        assertTrue(socket.isClosed)
        assertFalse("The session was still open.", engine.close())
        assertEquals(listOf(DisconnectReason.JOIN_FAILURE), collector.stopCollecting().disconnectReasons())
    }

    /**
     * A server Leave during the connection ends the room with the server's reason. connect() fails with
     * that reason, never with a cancellation the caller did not cause; the Leave aborts the publish it
     * waits for first, so connect() may also have returned by the time the session ends.
     */
    @Test
    fun serverLeaveDuringConnectEndsItWithTheServersReason() = runTest {
        val collector = EventCollector(room.events, coroutineRule.scope)
        val outcome = connectWaitingForItsMicrophone()

        simulateMessageFromServer(TestData.LEAVE)
        val error = outcome.await()

        assertTrue(
            "Expected a return or a ConnectException(SERVER_SHUTDOWN), got $error",
            error == null || (error is RoomException.ConnectException && error.reason == DisconnectReason.SERVER_SHUTDOWN),
        )
        assertEquals(Room.State.DISCONNECTED, room.state)
        assertEquals(listOf(DisconnectReason.SERVER_SHUTDOWN), collector.stopCollecting().disconnectReasons())
    }

    /**
     * The engine ending the session while connect() still waits makes connect() fail with the reason.
     */
    @Test
    fun sessionEndedByTheEngineDuringConnectFailsItWithTheReason() = runTest {
        val collector = EventCollector(room.events, coroutineRule.scope)
        val outcome = connectWaitingForItsMicrophone()

        room.onEngineDisconnected(DisconnectReason.PARTICIPANT_REMOVED)
        val error = outcome.await()

        assertTrue("Expected a ConnectException, got $error", error is RoomException.ConnectException)
        assertEquals(DisconnectReason.PARTICIPANT_REMOVED, (error as RoomException.ConnectException).reason)
        assertEquals(Room.State.DISCONNECTED, room.state)
        assertTrue(component.rtcEngine().isClosed)
        assertEquals(listOf(DisconnectReason.PARTICIPANT_REMOVED), collector.stopCollecting().disconnectReasons())
    }

    /**
     * The server answered the join, but the room cannot apply the answer: the join fails before the
     * session could be closed the usual way. Its signal connection, already marked connected and
     * pinging, is closed with a Leave.
     */
    @Test
    fun joinResponseThatCannotBeAppliedReleasesTheSignalConnection() = runTest {
        val outcome = async { runCatching { room.connect(TestData.EXAMPLE_URL, "token") }.exceptionOrNull() }
        prepareSignal(joinWithoutParticipant)

        val error = outcome.await()
        assertTrue("Expected a ConnectException, got $error", error is RoomException.ConnectException)
        val socket = wsFactory.ws
        assertTrue("The socket was left open.", socket.isClosed)
        assertTrue("No Leave was sent.", socket.sentSignalRequests().any { it.hasLeave() })
        val engine = component.rtcEngine()
        assertFalse("The signal client still counts as connected.", engine.client.isConnected)
        assertEquals(ConnectionState.DISCONNECTED, engine.connectionState)
        assertEquals(Room.State.DISCONNECTED, room.state)
    }

    /**
     * After such a join, a publish is refused at once instead of waiting for a server that is gone.
     */
    @Test
    fun publishAfterAnAbortedJoinFailsFast() = runTest {
        val outcome = async { runCatching { room.connect(TestData.EXAMPLE_URL, "token") }.exceptionOrNull() }
        prepareSignal(joinWithoutParticipant)
        assertTrue(outcome.await() is RoomException.ConnectException)
        val startedAt = testScheduler.currentTime

        assertFalse(room.localParticipant.publishAudioTrack(createMockLocalAudioTrack()))

        assertEquals(startedAt, testScheduler.currentTime)
    }

    /**
     * disconnect() during a connection still ends connect() as a cancellation, but only once the room
     * is DISCONNECTED. The room reports the app's own disconnect, CLIENT_INITIATED.
     */
    @Test
    fun disconnectDuringConnectEndsItAfterTheTeardown() = runTest {
        val collector = EventCollector(room.events, coroutineRule.scope)
        var error: Throwable? = null
        var stateWhenThrown: Room.State? = null
        val job = coroutineRule.scope.launch {
            try {
                room.connect(TestData.EXAMPLE_URL, "token")
            } catch (e: Throwable) {
                error = e
                stateWhenThrown = room.state
            }
        }
        room::state.flow.takeWhile { it != Room.State.CONNECTING }.collect()

        room.disconnect()
        job.join()

        assertTrue("Expected a cancellation, got $error", error is CancellationException)
        assertEquals(Room.State.DISCONNECTED, stateWhenThrown)
        assertEquals(listOf(DisconnectReason.CLIENT_INITIATED), collector.stopCollecting().disconnectReasons())
    }

    /**
     * A disconnect() that sees CONNECTING sees the attempt of that connect too, even while connect()
     * is still setting up the session: it cancels the attempt before it opens a socket.
     */
    @Test
    fun disconnectQueuedBehindConnectCancelsTheNewAttempt() = runTest {
        val inSetup = CountDownLatch(1)
        val proceed = CountDownLatch(1)
        val connectOutcome = AtomicReference<Result<Unit>>()
        val connecting = thread(start = false, name = "connect") {
            connectOutcome.set(runBlocking { runCatching { room.connect(TestData.EXAMPLE_URL, "token") }.map { } })
        }
        // Run inline on the threads that publish the states: inside connect()'s setup, then inside the
        // teardown, before it cancels anything of the session.
        val hooks = CoroutineScope(Dispatchers.Unconfined).launch {
            room::state.flow.first { it == Room.State.CONNECTING }
            inSetup.countDown()
            proceed.await(10, TimeUnit.SECONDS)
            room::state.flow.first { it == Room.State.DISCONNECTED }
            // Whatever the connection attempt still does despite the teardown, it does first.
            if (Thread.currentThread() !== connecting) {
                awaitWaitingOrEnded(connecting)
            }
        }
        // The disconnect has cancelled what it saw and goes for the state lock: let connect() go on.
        room.beforeTeardownLock = { proceed.countDown() }
        val socketsBefore = wsFactory.createdWebSocketCount
        connecting.start()
        try {
            assertTrue("connect() never reached its setup.", inSetup.await(5, TimeUnit.SECONDS))
            val disconnecting = thread(name = "disconnect") { room.disconnect() }
            disconnecting.join(5_000)
            connecting.join(5_000)
            assertFalse(disconnecting.isAlive)
            assertFalse(connecting.isAlive)
        } finally {
            proceed.countDown()
            hooks.cancel()
            room.beforeTeardownLock = null
        }

        assertEquals("The cancelled attempt opened a socket.", socketsBefore, wsFactory.createdWebSocketCount)
        assertEquals(Room.State.DISCONNECTED, room.state)
        assertTrue(
            "connect() did not end as a cancellation: ${connectOutcome.get()}",
            connectOutcome.get()?.exceptionOrNull() is CancellationException,
        )
    }

    /**
     * connect() keeps the `Nothing?` result type it has always had: code compiled against it casts
     * the result, so another type would fail that code at run time.
     */
    @Test
    fun connectReturnsNull() = runTest {
        val outcome = async {
            val returned: Nothing? = room.connect(TestData.EXAMPLE_URL, "token")
            returned
        }
        prepareSignal()

        assertNull(outcome.await())
        assertEquals(Room.State.CONNECTING, room.state)
    }
}
