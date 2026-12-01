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
import io.livekit.android.room.participant.Participant
import io.livekit.android.room.track.LocalVideoTrack
import io.livekit.android.room.track.LocalVideoTrackOptions
import io.livekit.android.room.track.VideoCaptureParameter
import io.livekit.android.test.MockE2ETest
import io.livekit.android.test.assert.assertIsClass
import io.livekit.android.test.events.EventCollector
import io.livekit.android.test.mock.MockEglBase
import io.livekit.android.test.mock.MockRTCThreadToken
import io.livekit.android.test.mock.MockVideoStreamTrack
import io.livekit.android.test.mock.TestData
import io.livekit.android.test.util.awaitBounded
import io.livekit.android.test.util.toPBByteString
import io.livekit.android.util.flow
import io.livekit.android.util.toOkioByteString
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.Job
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.advanceUntilIdle
import livekit.LivekitRtc
import livekit.org.webrtc.MockPeerConnectionFactory
import livekit.org.webrtc.PeerConnection
import livekit.org.webrtc.VideoCapturer
import livekit.org.webrtc.VideoSource
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotSame
import org.junit.Assert.assertNull
import org.junit.Assert.assertSame
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith
import org.mockito.Mockito
import org.mockito.Mockito.mock
import org.robolectric.RobolectricTestRunner
import java.io.IOException
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference
import kotlin.concurrent.thread

@ExperimentalCoroutinesApi
@RunWith(RobolectricTestRunner::class)
class SwitchRoomMockE2ETest : MockE2ETest() {

    private var switchResult: Result<Unit>? = null

    private fun launchSwitch(
        url: String = "ws://www.example2.com",
        token: String = "token_b",
    ): Job {
        switchResult = null
        return coroutineRule.scope.launch {
            switchResult = room.switchRoom(url, token)
        }
    }

    private fun TestScope.completeSwitchHandshake(
        joinResponse: LivekitRtc.SignalResponse = TestData.JOIN_B,
        offer: LivekitRtc.SignalResponse = TestData.OFFER_B,
    ) {
        testScheduler.advanceTimeBy(1000)
        wsFactory.listener.onOpen(wsFactory.ws, createOpenResponse(wsFactory.request))
        simulateMessageFromServer(joinResponse)
        testScheduler.advanceTimeBy(1000)
        simulateMessageFromServer(offer)
        getSubscriberPeerConnection().moveToIceConnectionState(PeerConnection.IceConnectionState.CONNECTED)
        advanceUntilIdle()
    }

    private suspend fun TestScope.switchRoom(
        joinResponse: LivekitRtc.SignalResponse = TestData.JOIN_B,
    ): Result<Unit> {
        val job = launchSwitch()
        completeSwitchHandshake(joinResponse)
        job.join()
        return switchResult!!
    }

    @Test
    fun switchRoomConnectsToNewRoom() = runTest {
        connect()

        val result = switchRoom()

        assertTrue(result.isSuccess)
        assertEquals(Room.State.CONNECTED, room.state)
        assertEquals("room_b_name", room.name)
        assertTrue(room.remoteParticipants.containsKey(Participant.Identity(TestData.REMOTE_PARTICIPANT_B.identity)))
    }

    @Test
    fun switchRoomNeverDisconnects() = runTest {
        connect()

        val stateHistory = mutableListOf<Room.State>()
        val stateJob = coroutineRule.scope.launch {
            room::state.flow.collect { stateHistory.add(it) }
        }

        switchRoom()
        stateJob.cancel()

        assertFalse(stateHistory.contains(Room.State.DISCONNECTED))
        assertTrue(stateHistory.contains(Room.State.SWITCHING))
    }

    @Test
    fun switchRoomTearsDownOldTransport() = runTest {
        connect()
        val oldWs = wsFactory.ws
        val oldSub = getSubscriberPeerConnection()
        val oldPub = getPublisherPeerConnection()

        switchRoom()

        assertTrue(oldWs.isClosed)
        assertEquals(PeerConnection.IceConnectionState.CLOSED, oldSub.iceConnectionState())
        assertEquals(PeerConnection.IceConnectionState.CLOSED, oldPub.iceConnectionState())
        assertNotSame(oldWs, wsFactory.ws)
        assertNotSame(oldSub, getSubscriberPeerConnection())
        assertNotSame(oldPub, getPublisherPeerConnection())
    }

    @Test
    fun switchRoomEventSequence() = runTest {
        connect()
        simulateMessageFromServer(TestData.PARTICIPANT_JOIN)
        advanceUntilIdle()

        val collector = EventCollector(room.events, coroutineRule.scope)
        switchRoom()
        val events = collector.stopCollecting()

        assertIsClass(RoomEvent.RoomSwitching::class.java, events.first())
        assertTrue(events.any { it is RoomEvent.ParticipantDisconnected })
        assertIsClass(RoomEvent.RoomSwitched::class.java, events.last())
        assertFalse(events.any { it is RoomEvent.Disconnected })
        assertFalse(events.any { it is RoomEvent.Connected })
    }

    @Test
    fun switchRoomRepublishesSameTrackObjects() = runTest {
        connect()
        val source = mock(VideoSource::class.java)
        val capturer = mock(VideoCapturer::class.java)
        val videoTrack = createLocalVideoTrack(source, capturer)
        room.localParticipant.publishVideoTrack(videoTrack)

        val result = switchRoom()

        assertTrue(result.isSuccess)
        assertEquals(1, room.localParticipant.videoTrackPublications.size)
        assertSame(videoTrack, room.localParticipant.videoTrackPublications.first().second)
        Mockito.verify(capturer, Mockito.never()).stopCapture()
        Mockito.verify(capturer, Mockito.never()).dispose()
        Mockito.verify(source, Mockito.never()).dispose()

        val sentAddTrack = wsFactory.ws.sentRequests.any { requestString ->
            LivekitRtc.SignalRequest.newBuilder()
                .mergeFrom(requestString.toPBByteString())
                .build()
                .hasAddTrack()
        }
        assertTrue(sentAddTrack)
    }

    /**
     * A track that could not be republished into one room must still be tried in the next:
     * dropping it would leave every later match without it.
     */
    @Test
    fun trackRefusedInOneSwitchIsRepublishedByTheNext() = runTest {
        connect()
        room.keepLocalMediaOnDisconnect = true
        assertTrue(room.localParticipant.setMicrophoneEnabled(true))
        val audioTrack = room.localParticipant.audioTrackPublications.first().second
        val recorder = component.audioRecordPrewarmer()

        // The microphone is taken while the first switch republishes.
        recorder.canRecord = false
        assertTrue(switchRoom().isSuccess)
        assertTrue(room.localParticipant.audioTrackPublications.isEmpty())

        recorder.canRecord = true
        assertTrue(switchRoom().isSuccess)

        assertEquals(1, room.localParticipant.audioTrackPublications.size)
        assertSame(audioTrack, room.localParticipant.audioTrackPublications.first().second)
    }

    @Test
    fun secondSwitchAbortsFirst() = runTest {
        connect()

        // Start switch to B, but never let its handshake finish.
        val jobB = launchSwitch(url = "ws://www.example-b.com", token = "token_b")
        testScheduler.advanceTimeBy(1000)
        val resultBBeforeAbort = switchResult
        val wsB = wsFactory.ws
        val listenerB = wsFactory.listener

        // Immediately skip again to C.
        val jobC = coroutineRule.scope.launch {
            switchResult = room.switchRoom("ws://www.example-c.com", "token_c")
        }
        completeSwitchHandshake(joinResponse = TestData.joinResponse(roomName = "room_c_name"))
        jobB.join()
        jobC.join()

        // Late JOIN for B lands on the abandoned socket and must be ignored.
        listenerB.onMessage(wsB, TestData.JOIN_B.toOkioByteString())
        advanceUntilIdle()

        assertNull(resultBBeforeAbort)
        assertTrue(switchResult!!.isSuccess)
        assertEquals(Room.State.CONNECTED, room.state)
        assertEquals("room_c_name", room.name)
    }

    @Test
    fun disconnectDuringSwitchRetainsMedia() = runTest {
        connect()
        room.keepLocalMediaOnDisconnect = true
        val source = mock(VideoSource::class.java)
        val videoTrack = createLocalVideoTrack(source = source)
        room.localParticipant.defaultVideoTrack = videoTrack
        room.localParticipant.publishVideoTrack(videoTrack)

        val job = launchSwitch()
        testScheduler.advanceTimeBy(1000)
        room.disconnect()
        job.join()
        advanceUntilIdle()

        assertEquals(Room.State.DISCONNECTED, room.state)
        Mockito.verify(source, Mockito.never()).dispose()

        room.release()
        Mockito.verify(source, Mockito.times(1)).dispose()
    }

    @Test
    fun switchRoomFromDisconnectedFails() = runTest {
        connect()
        room.disconnect()

        val result = room.switchRoom("ws://www.example2.com", "token_b")

        assertTrue(result.isFailure)
    }

    @Test
    fun switchRoomDuringInitialConnectFails() = runTest {
        // Start a connect but never deliver the join response.
        val connectJob = coroutineRule.scope.launch {
            runCatching { room.connect(url = "ws://www.example.com", token = "token") }
        }
        testScheduler.advanceTimeBy(100)
        assertEquals(Room.State.CONNECTING, room.state)

        val result = room.switchRoom("ws://www.example2.com", "token_b")

        assertTrue(result.isFailure)
        connectJob.cancel()
        advanceUntilIdle()
    }

    @Test
    fun abortedSwitchDoesNotPoisonNextSwitch() = runTest {
        connect()

        // Switch to B fails after B's socket errors out, but a switch to C has
        // already replaced it: C must succeed and stay connected.
        val jobB = launchSwitch(url = "ws://www.example-b.com", token = "token_b")
        testScheduler.advanceTimeBy(1000)

        val jobC = coroutineRule.scope.launch {
            switchResult = room.switchRoom("ws://www.example-c.com", "token_c")
        }
        completeSwitchHandshake(joinResponse = TestData.joinResponse(roomName = "room_c_name"))
        jobB.join()
        jobC.join()
        advanceUntilIdle()

        assertTrue(switchResult!!.isSuccess)
        assertEquals(Room.State.CONNECTED, room.state)
        assertEquals("room_c_name", room.name)
    }

    /**
     * A switch starts a session of its own: RoomSwitching and everything after carry the new id, and
     * the old room's participants leave with the old one.
     */
    @Test
    fun switchEventsCarryTheirSessions() = runTest {
        connect()
        simulateMessageFromServer(TestData.PARTICIPANT_JOIN)
        advanceUntilIdle()
        val old = room.sessionId
        val collector = EventCollector(room.events, coroutineRule.scope)

        assertTrue(switchRoom().isSuccess)
        val events = collector.stopCollecting()

        assertEquals(old + 1, room.sessionId)
        assertEquals(old, events.filterIsInstance<RoomEvent.ParticipantDisconnected>().single().sessionId)
        assertEquals(old + 1, events.filterIsInstance<RoomEvent.RoomSwitching>().single().sessionId)
        assertEquals(old + 1, events.filterIsInstance<RoomEvent.RoomSwitched>().single().sessionId)
        assertEquals(old + 1, room.remoteParticipants.values.single().sessionId)
    }

    @Test
    fun switchRoomFailureDisconnects() = runTest {
        connect()
        val connectedSession = room.sessionId
        val collector = EventCollector(room.events, coroutineRule.scope)

        val job = launchSwitch()
        testScheduler.advanceTimeBy(1000)
        // Fail the new socket.
        wsFactory.listener.onFailure(wsFactory.ws, IOException("mock failure"), null)
        advanceUntilIdle()
        job.join()

        assertTrue(switchResult!!.isFailure)
        assertEquals(Room.State.DISCONNECTED, room.state)
        // The teardown ends the session the switch started.
        assertEquals(
            connectedSession + 1,
            collector.stopCollecting().filterIsInstance<RoomEvent.Disconnected>().single().sessionId,
        )

        // Recovery via a fresh connect must work.
        connect()
        assertEquals(Room.State.CONNECTED, room.state)
    }

    /**
     * A switch whose teardown cannot release the old room's transport fails, and the room
     * disconnects, which retries the release. Going on would build the new session next to the old
     * transport and leave the room switching for good.
     */
    @Test
    fun switchThatCannotReleaseTheOldTransportFailsAndDisconnects() = runTest {
        connect()
        val oldPublisher = getPublisherPeerConnection()
        val oldSubscriber = getSubscriberPeerConnection()
        oldPublisher.onDispose = {
            oldPublisher.onDispose = null
            throw IllegalStateException("PeerConnection dispose failed")
        }

        val job = launchSwitch()
        // The new room answers, as it would for a switch that went on.
        wsFactory.listener.onOpen(wsFactory.ws, createOpenResponse(wsFactory.request))
        simulateMessageFromServer(TestData.JOIN_B)
        simulateMessageFromServer(TestData.OFFER_B)
        advanceUntilIdle()
        job.join()

        assertTrue(switchResult!!.isFailure)
        assertEquals(Room.State.DISCONNECTED, room.state)
        assertTrue(oldSubscriber.isDisposed)
        connect()
        assertEquals(Room.State.CONNECTED, room.state)
    }

    /**
     * A switch that fails after the new room admitted this participant (here the new room's peer
     * connections cannot be built) tells that room it leaves. Closing the socket alone would leave the
     * room waiting for a participant that never comes back.
     */
    @Test
    fun switchFailingAfterTheJoinResponseTellsTheNewRoomItLeaves() = runTest {
        connect()
        val factory = component.peerConnectionFactory() as MockPeerConnectionFactory
        // The new room's publisher is built, its subscriber is not.
        factory.peerConnectionLimit = factory.peerConnections.size + 1
        val collector = EventCollector(room.events, coroutineRule.scope)
        val socketsBefore = wsFactory.createdWebSocketCount

        val job = launchSwitch()
        testScheduler.advanceTimeBy(1000)
        assertEquals(socketsBefore + 1, wsFactory.createdWebSocketCount)
        val newRoomSocket = wsFactory.ws
        wsFactory.listener.onOpen(newRoomSocket, createOpenResponse(wsFactory.request))
        simulateMessageFromServer(TestData.JOIN_B)
        advanceUntilIdle()
        job.join()

        assertTrue(switchResult!!.isFailure)
        assertEquals(Room.State.DISCONNECTED, room.state)
        assertTrue(
            "The new room was not told that the participant leaves.",
            newRoomSocket.sentSignalRequests().any { it.hasLeave() },
        )
        val reasons = collector.stopCollecting().filterIsInstance<RoomEvent.Disconnected>().map { it.reason }
        assertEquals(listOf(DisconnectReason.JOIN_FAILURE), reasons)
    }

    /**
     * A disconnect report for a session that a newer switch replaced while the report was on its way
     * leaves that switch alone: it neither waits for the switch to finish nor tears it down.
     *
     * The report arrives while the switch that started its session still tears the old room's
     * connection down; it cancels that switch and waits for it. The app switches again meanwhile.
     */
    @Test
    fun disconnectReportOfAReplacedSessionDoesNotWaitForTheNewerSwitch() = runTest {
        connect()
        val reportedSession = room.sessionId + 1
        val oldSubscriber = getSubscriberPeerConnection()
        val inTeardown = CountDownLatch(1)
        val releaseTeardown = CountDownLatch(1)
        oldSubscriber.onDispose = {
            oldSubscriber.onDispose = null
            inTeardown.countDown()
            releaseTeardown.await(10, TimeUnit.SECONDS)
        }
        val socketsBefore = wsFactory.createdWebSocketCount
        val firstOutcome = AtomicReference<Result<Unit>>()
        val secondOutcome = AtomicReference<Result<Unit>>()
        val parked = setOf(Thread.State.WAITING, Thread.State.TIMED_WAITING)
        val firstSwitch = thread(name = "first-switch") {
            firstOutcome.set(runBlocking { room.switchRoom("ws://www.example-b.com", "token_b") })
        }
        val reporter: Thread
        val secondSwitch: Thread
        try {
            assertTrue("The first switch never tore the old connection down.", inTeardown.await(5, TimeUnit.SECONDS))
            assertEquals(reportedSession, room.sessionId)
            reporter = thread(name = "reporter") { room.onEngineDisconnected(DisconnectReason.UNKNOWN_REASON, reportedSession) }
            // The report cancelled the first switch, and waits for it to unwind.
            awaitBounded { reporter.state in parked }
            secondSwitch = thread(name = "second-switch") {
                secondOutcome.set(runBlocking { room.switchRoom("ws://www.example-c.com", "token_c") })
            }
            // The second switch waits for the first to let go of the old connection.
            awaitBounded { room.sessionId == reportedSession + 1 && secondSwitch.state in parked }
        } finally {
            releaseTeardown.countDown()
        }
        firstSwitch.join(5_000)
        assertFalse(firstSwitch.isAlive)
        // The second switch now joins the new room, and waits for its answer.
        awaitBounded { wsFactory.createdWebSocketCount == socketsBefore + 1 }
        val reportReturned = try {
            reporter.join(3_000)
            !reporter.isAlive
        } finally {
            completeSwitchHandshake(joinResponse = TestData.joinResponse(roomName = "room_c_name"))
            secondSwitch.join(5_000)
            reporter.join(5_000)
        }

        assertTrue("The report of a replaced session waited for the newer switch.", reportReturned)
        assertEquals(true, firstOutcome.get()?.isFailure)
        assertEquals(true, secondOutcome.get()?.isSuccess)
        assertEquals(Room.State.CONNECTED, room.state)
        assertEquals("room_c_name", room.name)
    }

    /**
     * A disconnect() that sees SWITCHING sees that switch too, even while switchRoom() is still
     * setting it up: it cancels the switch before the switch touches the old room's connection.
     */
    @Test
    fun disconnectDuringSwitchSetupCancelsTheSwitchBeforeItStarts() = runTest {
        connect()
        // No answer to the disconnect's Leave: the room's own teardown closes the engine.
        wsFactory.registerSignalRequestHandler { it.hasLeave() }
        val inSetup = CountDownLatch(1)
        val proceed = CountDownLatch(1)
        // Runs inline on the thread that publishes SWITCHING, inside switchRoom()'s setup.
        val setupBlocker = CoroutineScope(Dispatchers.Unconfined).launch {
            room::state.flow.first { it == Room.State.SWITCHING }
            inSetup.countDown()
            proceed.await(10, TimeUnit.SECONDS)
        }
        // The disconnect has cancelled what it saw and goes for the state lock: let switchRoom() go on.
        room.beforeTeardownLock = { proceed.countDown() }
        val socketsBefore = wsFactory.createdWebSocketCount
        val switchOutcome = AtomicReference<Result<Unit>>()
        val switching = thread(name = "switch") {
            switchOutcome.set(runBlocking { room.switchRoom("ws://www.example2.com", "token_b") })
        }
        try {
            assertTrue("switchRoom() never reached its setup.", inSetup.await(5, TimeUnit.SECONDS))
            val disconnecting = thread(name = "disconnect") { room.disconnect() }
            disconnecting.join(5_000)
            switching.join(5_000)
            assertFalse(disconnecting.isAlive)
            assertFalse(switching.isAlive)
        } finally {
            proceed.countDown()
            setupBlocker.cancel()
            room.beforeTeardownLock = null
        }

        assertEquals("The cancelled switch opened a socket.", socketsBefore, wsFactory.createdWebSocketCount)
        assertEquals(true, switchOutcome.get()?.isFailure)
        assertEquals(Room.State.DISCONNECTED, room.state)
        assertTrue(component.rtcEngine().isClosed)
    }

    private fun createLocalVideoTrack(
        source: VideoSource = mock(VideoSource::class.java),
        capturer: VideoCapturer = mock(VideoCapturer::class.java),
    ) = LocalVideoTrack(
        capturer = capturer,
        source = source,
        name = "",
        options = LocalVideoTrackOptions(
            isScreencast = false,
            deviceId = null,
            position = null,
            captureParams = VideoCaptureParameter(width = 1280, height = 720, maxFps = 30),
        ),
        rtcTrack = MockVideoStreamTrack(),
        peerConnectionFactory = component.peerConnectionFactory(),
        context = context,
        eglBase = MockEglBase(),
        defaultsManager = DefaultsManager(),
        trackFactory = mock(LocalVideoTrack.Factory::class.java),
        rtcThreadToken = MockRTCThreadToken(),
    )
}
