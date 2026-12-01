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

import io.livekit.android.events.DisconnectReason
import io.livekit.android.events.RoomEvent
import io.livekit.android.test.MockE2ETest
import io.livekit.android.test.events.EventCollector
import io.livekit.android.test.mock.TestData
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.withContext
import livekit.org.webrtc.PeerConnection
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import kotlin.concurrent.thread

/**
 * A coroutine of the engine's session that fails ends that session, once, with
 * `Disconnected(UNKNOWN_REASON)`, instead of reaching the thread's uncaught exception handler. A
 * failure that belongs to a session that has ended, or to a transport a full reconnect replaced,
 * leaves the session that is open alone.
 *
 * Failures are injected through coroutines of the session scope, from the test body or a helper
 * thread, never from inside SDK work: under the unconfined test dispatcher the engine ends the session
 * at the failing thread's next event-loop pump, which on a fresh thread comes before the injection
 * returns.
 */
@ExperimentalCoroutinesApi
@RunWith(RobolectricTestRunner::class)
class EngineFailureMockE2ETest : MockE2ETest() {

    private class InjectedError(message: String) : Error(message)

    private class EngineReport(val reason: DisconnectReason, val sessionId: Long?, val underSessionLock: Boolean)

    private fun List<RoomEvent>.disconnectReasons() = filterIsInstance<RoomEvent.Disconnected>().map { it.reason }

    /**
     * Declares the SDK failures the test expects, and checks that exactly these were recorded, one per
     * site. A failure that crossed a coroutine boundary may be recorded as a copy caused by the
     * original (kotlinx stack trace recovery).
     */
    private fun expectFailures(vararg expected: Pair<String, Throwable>) {
        expected.forEach { (site, _) -> sdkFailures.expect(site) }
        val recorded = sdkFailures.failures
        assertEquals(expected.map { it.first }.sorted(), recorded.map { it.first }.sorted())
        expected.forEach { (site, failure) ->
            val actual = recorded.single { it.first == site }.second
            assertTrue(
                "Expected $failure under \"$site\", got $actual",
                generateSequence(actual) { it.cause }.any { it === failure },
            )
        }
    }

    /**
     * Runs [block] on a new thread, outside the test thread's coroutine event loop, and waits for it.
     */
    private fun onHelperThread(block: () -> Unit) {
        val helper = thread(name = "engine-failure", block = block)
        helper.join(5_000)
        assertFalse("The helper thread did not finish.", helper.isAlive)
    }

    /**
     * Fails a new coroutine of [sessionScope] with [failure], as engine work that throws does.
     */
    private fun failIn(sessionScope: CoroutineScope, failure: Throwable) {
        onHelperThread { sessionScope.launch(start = CoroutineStart.UNDISPATCHED) { throw failure } }
    }

    /**
     * Records the engine's disconnect reports to the room, and passes them on.
     */
    private fun recordEngineReports(engine: RTCEngine): List<EngineReport> {
        val reports = mutableListOf<EngineReport>()
        val room = room
        engine.listener = object : RTCEngine.Listener by room {
            override fun onEngineDisconnected(reason: DisconnectReason, sessionId: Long?) {
                synchronized(reports) { reports += EngineReport(reason, sessionId, engine.holdsSessionLifecycleLock) }
                room.onEngineDisconnected(reason, sessionId)
            }
        }
        return reports
    }

    /**
     * Answers the rejoin of a full reconnect in progress, and connects both of its transports.
     */
    private fun TestScope.completeFullReconnect() {
        reconnectWebsocket()
        getPublisherPeerConnection().moveToIceConnectionState(PeerConnection.IceConnectionState.CONNECTED)
        connectPeerConnection()
        advanceUntilIdle()
    }

    /**
     * An offer the subscriber cannot apply fails the coroutine answering it. That ends the session
     * once, and the room can connect again.
     */
    @Test
    fun failedServerOfferEndsTheSessionOnce() = runTest {
        connect()
        val engine = component.rtcEngine()
        val collector = EventCollector(room.events, coroutineRule.scope)
        val failure = IllegalStateException("setRemoteDescription failed")
        getSubscriberPeerConnection().setRemoteDescriptionError = failure

        onHelperThread { simulateMessageFromServer(TestData.OFFER) }

        assertEquals(listOf(DisconnectReason.UNKNOWN_REASON), collector.stopCollecting().disconnectReasons())
        assertEquals(Room.State.DISCONNECTED, room.state)
        assertFalse(engine.close())
        expectFailures("RTCEngine" to failure)

        connect()
        assertEquals(Room.State.CONNECTED, room.state)
    }

    /**
     * Any coroutine of the open session that fails ends it. The report names the room session, and
     * is made outside the engine's session lock: the room's teardown needs it.
     */
    @Test
    fun failureInALiveSessionEndsItAndReportsItsSession() = runTest {
        connect()
        val engine = component.rtcEngine()
        val reports = recordEngineReports(engine)
        val collector = EventCollector(room.events, coroutineRule.scope)
        val sessionId = room.sessionId
        val failure = IllegalStateException("Engine work failed")

        failIn(engine.sessionScopeForTest(), failure)

        assertEquals(listOf(DisconnectReason.UNKNOWN_REASON), collector.stopCollecting().disconnectReasons())
        assertEquals(Room.State.DISCONNECTED, room.state)
        val report = synchronized(reports) { reports.single() }
        assertEquals(DisconnectReason.UNKNOWN_REASON, report.reason)
        assertEquals(sessionId, report.sessionId)
        assertFalse("Reported under the session lock.", report.underSessionLock)
        assertTrue(engine.isClosed)
        assertFalse(engine.close())
        expectFailures("RTCEngine" to failure)
    }

    /**
     * Crash B's shape: work that a close cancelled fails as it unwinds. The close owns the outcome,
     * so the failure is only recorded.
     */
    @Test
    fun failureOfWorkTheCloseCancelledEndsNothingElse() = runTest {
        connect()
        val engine = component.rtcEngine()
        val failure = IllegalStateException("Failed while unwinding after the close cancelled it")
        val work = engine.sessionScopeForTest().launch(start = CoroutineStart.UNDISPATCHED) {
            try {
                awaitCancellation()
            } finally {
                throw failure
            }
        }
        val collector = EventCollector(room.events, coroutineRule.scope)

        room.disconnect()

        assertTrue(work.isCancelled)
        assertEquals(listOf(DisconnectReason.CLIENT_INITIATED), collector.stopCollecting().disconnectReasons())
        assertEquals(Room.State.DISCONNECTED, room.state)
        expectFailures("RTCEngine" to failure)
    }

    /**
     * A failure reported to the handler of a session that has ended leaves the next session alone.
     */
    @Test
    fun failureOfAnEndedSessionLeavesTheNextOneAlone() = runTest {
        connect()
        val engine = component.rtcEngine()
        val endedSession = engine.sessionScopeForTest()
        room.disconnect()
        connect()
        val collector = EventCollector(room.events, coroutineRule.scope)
        val failure = IllegalStateException("Late failure of an ended session")

        failIn(endedSession, failure)

        assertEquals(emptyList<DisconnectReason>(), collector.stopCollecting().disconnectReasons())
        assertEquals(Room.State.CONNECTED, room.state)
        assertTrue(engine.isPublishable)
        expectFailures("RTCEngine" to failure)
    }

    /**
     * Work that outlived the close of its session (the close waits for it only so long) and fails once
     * a new session is open leaves that session alone.
     */
    @Test
    fun failureOfWorkThatOutlivedItsSessionLeavesTheNextOneAlone() = runTest {
        connect()
        val engine = component.rtcEngine()
        val release = CompletableDeferred<Unit>()
        val failure = IllegalStateException("Failed after its session ended")
        val work = engine.sessionScopeForTest().launch(start = CoroutineStart.UNDISPATCHED) {
            withContext(NonCancellable) { release.await() }
            throw failure
        }
        // The close waits for the work until its bound, then goes on without it.
        room.disconnect()
        connect()
        val collector = EventCollector(room.events, coroutineRule.scope)

        onHelperThread { release.complete(Unit) }

        assertTrue(work.isCompleted)
        assertEquals(emptyList<DisconnectReason>(), collector.stopCollecting().disconnectReasons())
        assertEquals(Room.State.CONNECTED, room.state)
        assertTrue(engine.isPublishable)
        expectFailures("RTCEngine" to failure)
    }

    /**
     * The session ends even when its report fails; the report's failure is contained and recorded.
     */
    @Test
    fun failedReportOfAFailedSessionIsContained() = runTest {
        connect()
        val engine = component.rtcEngine()
        val reportFailure = IllegalStateException("Disconnect report failed")
        engine.listener = object : RTCEngine.Listener by room {
            override fun onEngineDisconnected(reason: DisconnectReason, sessionId: Long?) {
                throw reportFailure
            }
        }
        val failure = IllegalStateException("Engine work failed")

        failIn(engine.sessionScopeForTest(), failure)

        assertTrue(engine.isClosed)
        expectFailures("RTCEngine" to failure, "RTCEngine.failure" to reportFailure)
    }

    /**
     * An Error that stops the session's teardown partway still ends the room: the session was marked
     * closed first, so nobody else would report it. The Error itself is recorded, not swallowed.
     */
    @Test
    fun errorThatStopsTheTeardownStillEndsTheRoom() = runTest {
        connect()
        val engine = component.rtcEngine()
        val recorder = component.audioRecordPrewarmer()
        val teardownError = InjectedError("Recorder stop failed")
        // The engine stops the recorder once it has released the peer connections.
        recorder.onStop = {
            recorder.onStop = null
            throw teardownError
        }
        val collector = EventCollector(room.events, coroutineRule.scope)
        val failure = IllegalStateException("Engine work failed")

        failIn(engine.sessionScopeForTest(), failure)

        assertEquals(listOf(DisconnectReason.UNKNOWN_REASON), collector.stopCollecting().disconnectReasons())
        assertEquals(Room.State.DISCONNECTED, room.state)
        assertTrue(engine.isClosed)
        expectFailures("RTCEngine" to failure, "RTCEngine.failure" to teardownError)
    }

    /**
     * Work of the transport a full reconnect replaces is cancelled by it, and may fail as it unwinds.
     * That failure belongs to the replaced transport: the session the reconnect recovers goes on.
     */
    @Test
    fun failureOfWorkAFullReconnectCancelledKeepsTheRecoveredSession() = runTest {
        room.setReconnectionType(ReconnectType.FORCE_FULL_RECONNECT)
        connect()
        val engine = component.rtcEngine()
        val failure = IllegalStateException("Failed while unwinding after a full reconnect cancelled it")
        val work = engine.sessionScopeForTest().launch(start = CoroutineStart.UNDISPATCHED) {
            try {
                awaitCancellation()
            } finally {
                throw failure
            }
        }
        val collector = EventCollector(room.events, coroutineRule.scope)

        disconnectPeerConnection()
        // The job's first attempt, a full reconnect, cancels the old transport's work.
        testScheduler.advanceTimeBy(1000)

        assertTrue(work.isCancelled)
        assertFalse("The failure of the replaced transport's work closed the session.", engine.isClosed)
        completeFullReconnect()

        assertEquals(emptyList<DisconnectReason>(), collector.stopCollecting().disconnectReasons())
        assertEquals(Room.State.CONNECTED, room.state)
        assertTrue(engine.isPublishable)
        expectFailures("RTCEngine" to failure)
    }
}
