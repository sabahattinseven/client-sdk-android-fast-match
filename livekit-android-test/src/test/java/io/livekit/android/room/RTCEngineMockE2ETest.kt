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

package io.livekit.android.room

import com.google.protobuf.ByteString
import io.livekit.android.ConnectOptions
import io.livekit.android.RoomOptions
import io.livekit.android.events.DisconnectReason
import io.livekit.android.events.RoomEvent
import io.livekit.android.room.network.ReconnectContext
import io.livekit.android.room.network.ReconnectPolicy
import io.livekit.android.room.track.TrackException
import io.livekit.android.test.MockE2ETest
import io.livekit.android.test.events.EventCollector
import io.livekit.android.test.events.FlowCollector
import io.livekit.android.test.mock.MockDataChannel
import io.livekit.android.test.mock.MockPeerConnection
import io.livekit.android.test.mock.SignalRequestHandler
import io.livekit.android.test.mock.TestData
import io.livekit.android.test.util.queuedRequestsForTest
import io.livekit.android.test.util.toPBByteString
import io.livekit.android.util.LKLog
import io.livekit.android.util.LoggingLevel
import io.livekit.android.util.TimeoutException
import io.livekit.android.util.flow
import io.livekit.android.util.toOkioByteString
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.flow.takeWhile
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runCurrent
import livekit.LivekitModels
import livekit.LivekitModels.DataPacket
import livekit.LivekitRtc
import livekit.org.webrtc.MockPeerConnectionFactory
import livekit.org.webrtc.PeerConnection
import livekit.org.webrtc.RTCStatsReport
import org.junit.Assert
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertSame
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import java.util.Collections
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import kotlin.concurrent.thread
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

@ExperimentalCoroutinesApi
@RunWith(RobolectricTestRunner::class)
class RTCEngineMockE2ETest : MockE2ETest() {

    lateinit var rtcEngine: RTCEngine

    @Before
    fun setupRTCEngine() {
        rtcEngine = component.rtcEngine()
    }

    /**
     * A stats request an app issued is invisible to the SDK's own teardown bookkeeping, and a
     * native request completing against a disposed peer connection crashes. The peer
     * connection must outlive every request that is still in flight.
     */
    @Test
    fun peerConnectionIsNotDisposedUnderAStatsRequestInFlight() = runTest {
        connect()
        val subscriber = getSubscriberPeerConnection()
        subscriber.holdStats = true
        var delivered = false
        rtcEngine.getSubscriberRTCStats { delivered = true }

        var disposedWhenDelivered: Boolean? = null
        val delivery = thread {
            Thread.sleep(150)
            disposedWhenDelivered = subscriber.isDisposed
            subscriber.deliverHeldStats()
        }
        room.disconnect()
        delivery.join()

        assertTrue(delivered)
        assertEquals(false, disposedWhenDelivered)
        assertTrue(subscriber.isDisposed)
    }

    /**
     * Once a teardown has started draining a transport's stats requests, a new request is not
     * issued: the drain would not wait for it.
     */
    @Test
    fun statsRequestedAfterTheDrainStartedAreNotIssued() = runTest {
        connect()
        val transport = checkNotNull(rtcEngine.publisher)
        transport.drainStats(1.seconds)
        val requests = getPublisherPeerConnection().statsRequestCount

        var report: RTCStatsReport? = null
        rtcEngine.getPublisherRTCStats { report = it }

        assertEquals(0, report?.statsMap?.size)
        assertEquals(requests, getPublisherPeerConnection().statsRequestCount)
    }

    /**
     * A stats request libwebrtc refuses ends with an empty report, not an exception at the caller
     * (the metrics loop, or the app), and is not counted: the next teardown does not wait for it.
     */
    @Test
    fun refusedStatsRequestIsNeitherThrownNorWaitedFor() = runTest {
        connect()
        getPublisherPeerConnection().statsError = IllegalArgumentException("The sender is gone.")
        var report: RTCStatsReport? = null

        val outcome = runCatching { rtcEngine.getPublisherRTCStats { report = it } }

        assertEquals(null, outcome.exceptionOrNull())
        assertEquals(0, report?.statsMap?.size)
        val drainStartedAt = testScheduler.currentTime
        checkNotNull(rtcEngine.publisher).drainStats(1.seconds)
        assertEquals("The drain waited for a request that was never issued.", drainStartedAt, testScheduler.currentTime)
    }

    /**
     * The transport keeps reporting while close() waits to dispose it. A transition back to
     * connected must not reopen the session, nor bring the room back from DISCONNECTED.
     */
    @Test
    fun iceTransitionDuringCloseDoesNotResurrectTheRoom() = runTest {
        connect()
        // No answer to the client's Leave: the room's own teardown closes the engine, after the
        // room has gone DISCONNECTED.
        wsFactory.registerSignalRequestHandler { request -> request.hasLeave() }
        val subscriber = getSubscriberPeerConnection()
        val room = room
        val closing = CountDownLatch(1)
        val releaseClose = CountDownLatch(1)
        val reopenedBy = Collections.synchronizedList(mutableListOf<String>())
        rtcEngine.listener = object : RTCEngine.Listener by room {
            override fun onTransportClosing() {
                room.onTransportClosing()
                // Held here, close() still has its transport, and the transport its listeners.
                closing.countDown()
                releaseClose.await(10, TimeUnit.SECONDS)
            }

            override fun onEngineConnected() {
                reopenedBy.add("onEngineConnected")
                room.onEngineConnected()
            }

            override fun onEngineReconnected() {
                reopenedBy.add("onEngineReconnected")
                room.onEngineReconnected()
            }
        }

        val disconnecting = thread(name = "disconnecting") { room.disconnect() }
        try {
            assertTrue("close() never stopped the transport's users.", closing.await(5, TimeUnit.SECONDS))
            assertTrue(rtcEngine.isClosed)
            assertEquals(Room.State.DISCONNECTED, room.state)
            val transport = thread(name = "transport") {
                subscriber.moveToIceConnectionState(PeerConnection.IceConnectionState.FAILED)
                subscriber.moveToIceConnectionState(PeerConnection.IceConnectionState.CONNECTED)
            }
            transport.join(5_000)

            assertFalse("The transport's callbacks are stuck behind the close.", transport.isAlive)
            // Neither the closing engine nor the room took the transitions up.
            assertEquals(emptyList<String>(), reopenedBy.toList())
            assertEquals(Room.State.DISCONNECTED, room.state)
        } finally {
            releaseClose.countDown()
        }
        disconnecting.join(5_000)

        assertFalse(disconnecting.isAlive)
        assertEquals(Room.State.DISCONNECTED, room.state)
        connect()
        assertEquals(Room.State.CONNECTED, room.state)
    }

    /**
     * An interrupt pending on the closing thread (an app worker cancelled with its task) must not
     * leave the session half closed, and is handed back to the thread afterwards.
     */
    @Test
    fun closeOnAnInterruptedThreadTearsDownAndKeepsTheInterrupt() = runTest {
        connect()
        val publisher = getPublisherPeerConnection()
        val ws = wsFactory.ws
        val outcome = AtomicReference<Result<Boolean>>()
        val stillInterrupted = AtomicBoolean(false)

        thread(name = "interrupted-closer") {
            Thread.currentThread().interrupt()
            outcome.set(runCatching { rtcEngine.close() })
            stillInterrupted.set(Thread.currentThread().isInterrupted)
        }.join(5_000)

        assertEquals(true, outcome.get().getOrThrow())
        assertTrue(publisher.isDisposed)
        assertTrue(ws.isClosed)
        assertEquals(ConnectionState.DISCONNECTED, rtcEngine.connectionState)
        assertTrue(stillInterrupted.get())
    }

    /**
     * A close() that fails to dispose the publisher still ends the session and closes the socket.
     * It keeps the recorder running though: native code may still record for that publisher.
     */
    @Test
    fun closeThatCannotReleaseThePublisherKeepsTheRecorderAndClosesTheSocket() = runTest {
        connect()
        val recorder = component.audioRecordPrewarmer()
        val track = room.localParticipant.createAudioTrack()
        assertTrue(room.localParticipant.publishAudioTrack(track))
        assertTrue(recorder.isRecording)
        val ws = wsFactory.ws
        getPublisherPeerConnection().onDispose = { throw IllegalStateException("PeerConnection dispose failed") }
        sdkFailures.expect("RTCEngine.teardown")

        val closed = rtcEngine.close()

        assertTrue(closed)
        assertTrue(ws.isClosed)
        assertEquals(ConnectionState.DISCONNECTED, rtcEngine.connectionState)
        assertTrue(recorder.isRecording)
        assertFalse(rtcEngine.close())
    }

    /**
     * A teardown step that fails while the app's logger fails on errors too: the close still runs the
     * steps after it, and the server's Leave still ends the room.
     */
    @Test
    fun failedTeardownStepWithAFailingLoggerStillEndsTheSession() = runTest {
        connect()
        val ws = wsFactory.ws
        val publisher = getPublisherPeerConnection()
        publisher.onDispose = {
            publisher.onDispose = null
            throw IllegalStateException("PeerConnection dispose failed")
        }
        val collector = EventCollector(room.events, coroutineRule.scope)
        // The failed release, and the logger failing on the error that keeps the recorder running.
        sdkFailures.expect("RTCEngine.teardown", count = 2)

        withLoggerFailingOnErrors {
            simulateMessageFromServer(
                with(LivekitRtc.SignalResponse.newBuilder()) {
                    leave = with(LivekitRtc.LeaveRequest.newBuilder()) {
                        action = LivekitRtc.LeaveRequest.Action.DISCONNECT
                        reason = LivekitModels.DisconnectReason.SERVER_SHUTDOWN
                        build()
                    }
                    build()
                },
            )
        }

        assertTrue(rtcEngine.isClosed)
        assertTrue("The signal connection was left open.", ws.isClosed)
        assertEquals(ConnectionState.DISCONNECTED, rtcEngine.connectionState)
        assertEquals(Room.State.DISCONNECTED, room.state)
        val reasons = collector.stopCollecting().filterIsInstance<RoomEvent.Disconnected>().map { it.reason }
        assertEquals(listOf(DisconnectReason.SERVER_SHUTDOWN), reasons)
    }

    private fun withLoggerFailingOnErrors(block: () -> Unit) {
        val previousLogger = LKLog.logger
        val previousLevel = LKLog.loggingLevel
        LKLog.logger = object : LKLog.Logger {
            override fun log(priority: LoggingLevel, t: Throwable?, message: String) {
                throw IllegalStateException("The app's logger failed.")
            }
        }
        LKLog.loggingLevel = LoggingLevel.ERROR
        try {
            block()
        } finally {
            LKLog.logger = previousLogger
            LKLog.loggingLevel = previousLevel
        }
    }

    @Test
    fun statsRequestedAfterDisconnectGetAnEmptyReport() = runTest {
        connect()
        room.disconnect()

        var report: RTCStatsReport? = null
        rtcEngine.getSubscriberRTCStats { report = it }

        assertEquals(0, report?.statsMap?.size)
    }

    @Test
    fun onlyTheCallThatClosesReportsHavingClosed() = runTest {
        connect()

        assertTrue(rtcEngine.close())
        assertFalse(rtcEngine.close())
    }

    /**
     * While a room switch or a disconnect is tearing the engine down, a Leave from the session
     * being left can still arrive. It must not be turned into a disconnect of its own.
     */
    @Test
    fun leaveOnAnAlreadyClosedEngineDoesNotDisconnectTheRoom() = runTest {
        connect()
        rtcEngine.close()
        val collector = EventCollector(room.events, coroutineRule.scope)

        rtcEngine.onLeave(
            with(LivekitRtc.LeaveRequest.newBuilder()) {
                action = LivekitRtc.LeaveRequest.Action.DISCONNECT
                reason = LivekitModels.DisconnectReason.SERVER_SHUTDOWN
                build()
            },
        )
        advanceUntilIdle()

        assertTrue(collector.stopCollecting().none { it is RoomEvent.Disconnected })
    }

    /**
     * A server Leave closes the session, then reports it. A report that fails must not escape to
     * whatever delivered the Leave: the signal collector, or OkHttp's reader thread for a Leave that
     * arrives before the join completed.
     */
    @Test
    fun failedReportOfAServerLeaveIsContained() = runTest {
        connect()
        val failure = IllegalStateException("Disconnect report failed")
        rtcEngine.listener = object : RTCEngine.Listener by room {
            override fun onEngineDisconnected(reason: DisconnectReason, sessionId: Long?) {
                throw failure
            }
        }
        sdkFailures.expect("RTCEngine.onLeave")

        rtcEngine.onLeave(
            with(LivekitRtc.LeaveRequest.newBuilder()) {
                action = LivekitRtc.LeaveRequest.Action.DISCONNECT
                reason = LivekitModels.DisconnectReason.SERVER_SHUTDOWN
                build()
            },
        )

        assertTrue(rtcEngine.isClosed)
        assertSame(failure, sdkFailures.failures.single().second)
    }

    /**
     * Records the engine's reports to the room, and passes them on.
     */
    private fun recordEngineDisconnects(): MutableList<Pair<DisconnectReason, Long?>> {
        val reported = mutableListOf<Pair<DisconnectReason, Long?>>()
        val room = room
        rtcEngine.listener = object : RTCEngine.Listener by room {
            override fun onEngineDisconnected(reason: DisconnectReason, sessionId: Long?) {
                synchronized(reported) { reported += reason to sessionId }
                room.onEngineDisconnected(reason, sessionId)
            }
        }
        return reported
    }

    /**
     * A server Leave reports the room session it ended, so that a report arriving late cannot end the
     * next one.
     */
    @Test
    fun serverLeaveReportsTheSessionItEnded() = runTest {
        connect()
        val reported = recordEngineDisconnects()

        rtcEngine.onLeave(
            with(LivekitRtc.LeaveRequest.newBuilder()) {
                action = LivekitRtc.LeaveRequest.Action.DISCONNECT
                reason = LivekitModels.DisconnectReason.SERVER_SHUTDOWN
                build()
            },
        )

        assertEquals(listOf<Pair<DisconnectReason, Long?>>(DisconnectReason.SERVER_SHUTDOWN to room.sessionId), reported)
        assertEquals(Room.State.DISCONNECTED, room.state)
    }

    /**
     * A reconnect that gives up reports the room session it ended.
     */
    @Test
    fun reconnectGiveUpReportsTheSessionItEnded() = runTest {
        connect()
        room.reconnectPolicy = object : ReconnectPolicy {
            override fun getNextRetryDelay(context: ReconnectContext): Duration? = null
        }
        val reported = recordEngineDisconnects()

        // The reconnect job runs on this thread and gives up at once.
        val reconnecting = thread(name = "reconnect-runner") { disconnectPeerConnection() }
        reconnecting.join(5_000)

        assertFalse(reconnecting.isAlive)
        assertEquals(listOf<Pair<DisconnectReason, Long?>>(DisconnectReason.UNKNOWN_REASON to room.sessionId), reported)
        assertEquals(Room.State.DISCONNECTED, room.state)
    }

    @Test
    fun connectionState() = runTest {
        val collector = FlowCollector(rtcEngine::connectionState.flow, coroutineRule.scope)
        connect()
        val events = collector.stopCollecting()
        println(events)
        assertEquals(3, events.size)
        assertEquals(ConnectionState.DISCONNECTED, events[0])
        assertEquals(ConnectionState.CONNECTING, events[1])
        assertEquals(ConnectionState.CONNECTED, events[2])
    }

    @Test
    fun iceServersSetOnJoin() = runTest {
        connect()
        val sentIceServers = TestData.JOIN.join.iceServersList
            .map { it.toWebrtc() }
        val subPeerConnection = getSubscriberPeerConnection()

        assertEquals(sentIceServers, subPeerConnection.rtcConfig.iceServers)
    }

    @Test
    fun closesPublisherWhenSubscriberCreationFails() = runTest {
        val factory = component.peerConnectionFactory() as MockPeerConnectionFactory
        factory.peerConnectionLimit = 1

        // Joins on the engine directly, so that no room-level cleanup closes the publisher.
        val joinJob = async {
            runCatching { rtcEngine.join(TestData.EXAMPLE_URL, "token", ConnectOptions(), RoomOptions()) }
        }
        wsFactory.listener.onOpen(wsFactory.ws, createOpenResponse(wsFactory.request))
        simulateMessageFromServer(TestData.JOIN)

        assertTrue(joinJob.await().isFailure)
        val publisher = factory.peerConnections.single()
        assertEquals(PeerConnection.IceConnectionState.CLOSED, publisher.iceConnectionState())
    }

    /**
     * The signal client marks itself connected, and starts its request queue and pings, as soon as the
     * join response arrives, before the join resumes. A join cancelled in between, which a close cannot
     * reach yet, releases that signal client itself.
     */
    @Test
    fun joinCancelledWhileTheJoinResponseIsHandledReleasesTheSignalClient() = runTest {
        // Joins on the engine directly, so that no room-level rollback closes anything.
        val joinJob = launch { rtcEngine.join(TestData.EXAMPLE_URL, "token", ConnectOptions(), RoomOptions()) }
        // Queued until the join response arrives, which sends it before the join resumes.
        rtcEngine.client.sendMuteTrack("TR_queued", true)
        wsFactory.registerSignalRequestHandler { request ->
            if (request.hasMute()) {
                joinJob.cancel()
                true
            } else {
                false
            }
        }
        wsFactory.listener.onOpen(wsFactory.ws, createOpenResponse(wsFactory.request))

        simulateMessageFromServer(TestData.JOIN)
        joinJob.join()

        assertTrue(joinJob.isCancelled)
        assertFalse("The signal client still counts as connected.", rtcEngine.client.isConnected)
        assertEquals(ConnectionState.DISCONNECTED, rtcEngine.connectionState)
        assertTrue(rtcEngine.isClosed)
    }

    @Test
    fun customRtcConfigWithEmptyIceServersUsesServerIceServers() = runTest {
        val connectJob = async {
            room.connect(
                url = TestData.EXAMPLE_URL,
                token = "token",
                options = ConnectOptions(
                    rtcConfig = PeerConnection.RTCConfiguration(emptyList()).apply {
                        iceTransportsType = PeerConnection.IceTransportsType.RELAY
                    },
                ),
            )
        }
        prepareSignal(TestData.JOIN)
        connectJob.await()
        connectPeerConnection()

        val subPeerConnection = getSubscriberPeerConnection()
        assertEquals(PeerConnection.IceTransportsType.RELAY, subPeerConnection.rtcConfig.iceTransportsType)
        val sentIceServers = TestData.JOIN.join.iceServersList
            .map { it.toWebrtc() }
        assertEquals(sentIceServers, subPeerConnection.rtcConfig.iceServers)
        assertEquals(
            PeerConnection.SdpSemantics.UNIFIED_PLAN,
            subPeerConnection.rtcConfig.sdpSemantics,
        )
        assertEquals(
            PeerConnection.ContinualGatheringPolicy.GATHER_CONTINUALLY,
            subPeerConnection.rtcConfig.continualGatheringPolicy,
        )
    }

    @Test
    fun roomConnectDoesNotHangOnWebSocketFailure() = runTest {
        val connectJob = async {
            try {
                room.connect(
                    url = TestData.EXAMPLE_URL,
                    token = "token",
                )
                null
            } catch (e: Throwable) {
                e
            }
        }

        room::state.flow
            .takeWhile { it != Room.State.CONNECTING }
            .collect()
        runCurrent()

        wsFactory.listener.onOpen(wsFactory.ws, createOpenResponse(wsFactory.request))
        // simulate websocket failure
        wsFactory.ws.cancel()
        advanceUntilIdle()

        val connectResult = connectJob.await()
        assertTrue("connect job should fail on websocket cancel", connectResult != null)
        assertTrue(
            "Expected RoomException.ConnectException, got $connectResult",
            connectResult is RoomException.ConnectException,
        )
    }

    @Test
    fun iceSubscriberConnect() = runTest {
        connect()
        assertEquals(
            TestData.OFFER.offer.sdp,
            getSubscriberPeerConnection().remoteDescription?.description,
        )

        val ws = wsFactory.ws
        val sentRequest = LivekitRtc.SignalRequest.newBuilder()
            .mergeFrom(ws.sentRequests[0].toPBByteString())
            .build()

        val subPeerConnection = getSubscriberPeerConnection()
        val localAnswer = subPeerConnection.localDescription ?: throw IllegalStateException("no answer was created.")
        assertTrue(sentRequest.hasAnswer())
        assertEquals(localAnswer.description, sentRequest.answer.sdp)
        assertEquals(localAnswer.type.canonicalForm(), sentRequest.answer.type)
        assertEquals(ConnectionState.CONNECTED, rtcEngine.connectionState)
        assertEquals(TestData.OFFER.offer.id, sentRequest.answer.id) // Offer id must match answer id
    }

    @Test
    fun icePublisherConnect() = runTest {
        connect()

        val ws = wsFactory.ws
        wsFactory.registerSignalRequestHandler { request ->
            if (request.hasOffer()) {
                val answer = with(LivekitRtc.SignalResponse.newBuilder()) {
                    answer = with(LivekitRtc.SessionDescription.newBuilder()) {
                        sdp = "remote_answer"
                        type = "answer"
                        id = request.offer.id
                        build()
                    }
                    build()
                }
                wsFactory.receiveMessage(answer)
                true
            }
            false
        }

        val publisher = rtcEngine.getPublisherPeerConnection() as MockPeerConnection

        ws.clearRequests()
        publisher.observer?.onRenegotiationNeeded()
        advanceUntilIdle()

        assertEquals(1, ws.sentRequests.size)
        val sentRequest = LivekitRtc.SignalRequest.newBuilder()
            .mergeFrom(ws.sentRequests[0].toPBByteString())
            .build()

        assertTrue(sentRequest.hasOffer())

        assertEquals("local_offer", sentRequest.offer.sdp)
        assertEquals("offer", sentRequest.offer.type)
        assertEquals(1, sentRequest.offer.id) // Offer id must match answer id
        assertEquals(PeerConnection.SignalingState.STABLE, publisher.signalingState())
        assertEquals(PeerConnection.PeerConnectionState.CONNECTED, publisher.connectionState())
    }

    @Test
    fun multiplePublisherOffersIncrementsIds() = runTest {
        connect()

        val ws = wsFactory.ws
        wsFactory.registerSignalRequestHandler { request ->
            if (request.hasOffer()) {
                val answer = with(LivekitRtc.SignalResponse.newBuilder()) {
                    answer = with(LivekitRtc.SessionDescription.newBuilder()) {
                        sdp = "remote_answer"
                        type = "answer"
                        id = request.offer.id
                        build()
                    }
                    build()
                }
                wsFactory.receiveMessage(answer)
                true
            }
            false
        }

        val publisher = rtcEngine.getPublisherPeerConnection() as MockPeerConnection

        for (i in 1..3) {
            ws.clearRequests()
            publisher.observer?.onRenegotiationNeeded()
            advanceUntilIdle()

            assertEquals(1, ws.sentRequests.size)
            val sentRequest = LivekitRtc.SignalRequest.newBuilder()
                .mergeFrom(ws.sentRequests[0].toPBByteString())
                .build()

            assertTrue(sentRequest.hasOffer())

            assertEquals("local_offer", sentRequest.offer.sdp)
            assertEquals("offer", sentRequest.offer.type)
            assertEquals(i, sentRequest.offer.id) // Offer id must match answer id
            assertEquals(PeerConnection.SignalingState.STABLE, publisher.signalingState())
            assertEquals(PeerConnection.PeerConnectionState.CONNECTED, publisher.connectionState())
        }
    }

    @Test
    fun offerIdMismatchIsIgnored() = runTest {
        connect()

        val goodHandler: SignalRequestHandler = { request ->
            if (request.hasOffer()) {
                val answer = with(LivekitRtc.SignalResponse.newBuilder()) {
                    answer = with(LivekitRtc.SessionDescription.newBuilder()) {
                        sdp = "remote_answer"
                        type = "answer"
                        id = request.offer.id
                        build()
                    }
                    build()
                }
                wsFactory.receiveMessage(answer)
                true
            }
            false
        }
        wsFactory.registerSignalRequestHandler(goodHandler)

        val publisher = rtcEngine.getPublisherPeerConnection() as MockPeerConnection
        publisher.observer?.onRenegotiationNeeded()
        advanceUntilIdle()
        assertEquals(PeerConnection.SignalingState.STABLE, publisher.signalingState())
        wsFactory.unregisterSignalRequestHandler(goodHandler)

        val oldIdHandler: SignalRequestHandler = { request ->
            if (request.hasOffer()) {
                val answer = with(LivekitRtc.SignalResponse.newBuilder()) {
                    answer = with(LivekitRtc.SessionDescription.newBuilder()) {
                        sdp = "remote_answer"
                        type = "answer"
                        id = 1
                        build()
                    }
                    build()
                }
                wsFactory.receiveMessage(answer)
                true
            }
            false
        }
        wsFactory.registerSignalRequestHandler(oldIdHandler)
        publisher.observer?.onRenegotiationNeeded()
        advanceUntilIdle()

        // Answer with old id must be ignored
        assertEquals(PeerConnection.SignalingState.HAVE_LOCAL_OFFER, publisher.signalingState())
        wsFactory.unregisterSignalRequestHandler(goodHandler)
    }

    @Test
    fun offerIdMismatchButZeroIsAccepted() = runTest {
        connect()

        val goodHandler: SignalRequestHandler = { request ->
            if (request.hasOffer()) {
                val answer = with(LivekitRtc.SignalResponse.newBuilder()) {
                    answer = with(LivekitRtc.SessionDescription.newBuilder()) {
                        sdp = "remote_answer"
                        type = "answer"
                        id = request.offer.id
                        build()
                    }
                    build()
                }
                wsFactory.receiveMessage(answer)
                true
            }
            false
        }
        wsFactory.registerSignalRequestHandler(goodHandler)

        val publisher = rtcEngine.getPublisherPeerConnection() as MockPeerConnection
        publisher.observer?.onRenegotiationNeeded()
        advanceUntilIdle()
        assertEquals(PeerConnection.SignalingState.STABLE, publisher.signalingState())
        wsFactory.unregisterSignalRequestHandler(goodHandler)

        val oldIdHandler: SignalRequestHandler = { request ->
            if (request.hasOffer()) {
                val answer = with(LivekitRtc.SignalResponse.newBuilder()) {
                    answer = with(LivekitRtc.SessionDescription.newBuilder()) {
                        sdp = "remote_answer"
                        type = "answer"
                        id = 0
                        build()
                    }
                    build()
                }
                wsFactory.receiveMessage(answer)
                true
            }
            false
        }
        wsFactory.registerSignalRequestHandler(oldIdHandler)
        publisher.observer?.onRenegotiationNeeded()
        advanceUntilIdle()

        // Answer with zero id must be accepted
        assertEquals(PeerConnection.SignalingState.STABLE, publisher.signalingState())
        wsFactory.unregisterSignalRequestHandler(goodHandler)
    }

    @Test
    fun reconnectOnFailure() = runTest {
        connect()
        val oldWs = wsFactory.ws
        wsFactory.listener.onFailure(oldWs, Exception(), null)
        testScheduler.advanceTimeBy(1000)
        val newWs = wsFactory.ws
        Assert.assertNotEquals(oldWs, newWs)
    }

    @Test
    fun reconnectOnSubscriberFailure() = runTest {
        connect()
        val oldWs = wsFactory.ws

        val subPeerConnection = getSubscriberPeerConnection()
        subPeerConnection.moveToIceConnectionState(PeerConnection.IceConnectionState.FAILED)
        testScheduler.advanceTimeBy(1000)

        val newWs = wsFactory.ws
        Assert.assertNotEquals(oldWs, newWs)
    }

    @Test
    fun reconnectOnPublisherFailure() = runTest {
        connect()
        val oldWs = wsFactory.ws

        val pubPeerConnection = getPublisherPeerConnection()
        pubPeerConnection.moveToIceConnectionState(PeerConnection.IceConnectionState.FAILED)
        testScheduler.advanceTimeBy(1000)

        val newWs = wsFactory.ws
        Assert.assertNotEquals(oldWs, newWs)
    }

    @Test
    fun refreshToken() = runTest {
        connect()

        val oldToken = wsFactory.request.header("Authorization")
            ?.split(" ")
            ?.get(1)
        wsFactory.listener.onMessage(wsFactory.ws, TestData.REFRESH_TOKEN.toOkioByteString())
        wsFactory.listener.onFailure(wsFactory.ws, Exception(), null)

        testScheduler.advanceUntilIdle()
        val newToken = wsFactory.request.header("Authorization")
            ?.split(" ")
            ?.get(1)
        Assert.assertNotEquals(oldToken, newToken)
        assertEquals(TestData.REFRESH_TOKEN.refreshToken, newToken)
    }

    @Test
    fun relayConfiguration() = runTest {
        connect(
            with(TestData.JOIN.toBuilder()) {
                join = with(join.toBuilder()) {
                    clientConfiguration = with(LivekitModels.ClientConfiguration.newBuilder()) {
                        forceRelay = LivekitModels.ClientConfigSetting.ENABLED
                        build()
                    }
                    build()
                }
                build()
            },
        )

        val subPeerConnection = getSubscriberPeerConnection()
        assertEquals(PeerConnection.IceTransportsType.RELAY, subPeerConnection.rtcConfig.iceTransportsType)
    }

    @Test
    fun participantIdOnReconnect() = runTest {
        connect()
        wsFactory.listener.onFailure(wsFactory.ws, Exception(), null)

        testScheduler.advanceTimeBy(1000)
        wsFactory.listener.onOpen(wsFactory.ws, createOpenResponse(wsFactory.request))
        simulateMessageFromServer(TestData.RECONNECT)

        val sid = wsFactory.request.url.queryParameter(SignalClient.CONNECT_QUERY_PARTICIPANT_SID)
        assertEquals(TestData.JOIN.join.participant.sid, sid)
    }

    @Test
    fun publishDataRejectsLargePacket() = runTest {
        connect()
        val pubDataChannel = getPublisherPeerConnection()
            .dataChannels[RTCEngine.RELIABLE_DATA_CHANNEL_LABEL] as MockDataChannel

        val oversizedPayload = ByteArray(RTCEngine.MAX_DATA_PACKET_SIZE + 1)
        val result = room.localParticipant.publishData(oversizedPayload)

        assertTrue(result.isFailure)
        assertTrue(
            "Expected IllegalArgumentException, got ${result.exceptionOrNull()}",
            result.exceptionOrNull() is IllegalArgumentException,
        )
        assertEquals(0, pubDataChannel.sentBuffers.size)
    }

    @Test
    fun resendReliableMessagesReplaysFullPayloadAcrossMultipleResumes() = runTest {
        connect()
        val pubPeerConnection = getPublisherPeerConnection()
        val pubDataChannel = pubPeerConnection
            .dataChannels[RTCEngine.RELIABLE_DATA_CHANNEL_LABEL] as MockDataChannel
        pubDataChannel.consumeSentBuffer = true

        val payload = "hello-resume".toByteArray()
        val publishResult = room.localParticipant.publishData(payload)
        assertTrue(publishResult.isSuccess)

        // Two consecutive resumes without server progress (lastMessageSeq=0 pops nothing).
        rtcEngine.resendReliableMessagesForResume(0)
        rtcEngine.resendReliableMessagesForResume(0)

        // 1 initial publish + 2 replays.
        assertEquals(3, pubDataChannel.sentPayloads.size)

        // Both replays must carry the original payload, not an empty buffer.
        val replay1 = DataPacket.parseFrom(pubDataChannel.sentPayloads[1])
        val replay2 = DataPacket.parseFrom(pubDataChannel.sentPayloads[2])
        assertArrayEquals(payload, replay1.user.payload.toByteArray())
        assertArrayEquals(payload, replay2.user.payload.toByteArray())
    }

    @Test
    fun resendReliableMessagesReturnsFailureWhenReplaySendFails() = runTest {
        connect()
        val pubPeerConnection = getPublisherPeerConnection()
        val pubDataChannel = pubPeerConnection
            .dataChannels[RTCEngine.RELIABLE_DATA_CHANNEL_LABEL] as MockDataChannel

        val publishResult = room.localParticipant.publishData("queued".toByteArray())
        assertTrue(publishResult.isSuccess)

        pubDataChannel.sendResult = false

        val resendResult = rtcEngine.resendReliableMessagesForResume(0)
        assertTrue(resendResult.isFailure)
        assertTrue(resendResult.exceptionOrNull() is RoomException.ConnectException)
    }

    /**
     * A data channel released underneath the replay, as a teardown does, fails the replay instead of
     * throwing into the reconnect.
     */
    @Test
    fun reliableReplayOnAReleasedChannelReturnsFailure() = runTest {
        connect()
        val pubDataChannel = getPublisherPeerConnection()
            .dataChannels[RTCEngine.RELIABLE_DATA_CHANNEL_LABEL] as MockDataChannel
        assertTrue(room.localParticipant.publishData("queued".toByteArray()).isSuccess)
        // Released without a state change reaching its manager first.
        pubDataChannel.unregisterObserver()
        pubDataChannel.dispose()
        // Released behind its manager's back, so the teardown's own release of it fails, on the RTC thread.
        sdkFailures.expect("RTCThread")

        val resendResult = rtcEngine.resendReliableMessagesForResume(0)

        assertTrue(resendResult.isFailure)
        assertTrue(resendResult.exceptionOrNull() is RoomException.ConnectException)
    }

    /**
     * A data channel released underneath a resume's SyncState is left out of it.
     */
    @Test
    fun syncStateLeavesOutADataChannelReleasedUnderneathIt() = runTest {
        connect()
        (getPublisherPeerConnection().dataChannels[RTCEngine.RELIABLE_DATA_CHANNEL_LABEL] as MockDataChannel).dispose()
        // Released behind its manager's back, so the teardown's own release of it fails, on the RTC thread.
        sdkFailures.expect("RTCThread")

        rtcEngine.sendSyncState(LivekitRtc.UpdateSubscription.getDefaultInstance(), emptyList())

        val syncState = wsFactory.ws.sentSignalRequests().last { it.hasSyncState() }.syncState
        assertEquals(listOf(RTCEngine.LOSSY_DATA_CHANNEL_LABEL), syncState.dataChannelsList.map { it.label })
    }

    /**
     * Regression: an AddTrack timeout used to leave the cid in pendingTrackResolvers,
     * poisoning every subsequent publish of the same track with DuplicateTrackException
     * until the connection was torn down (or the server eventually responded.
     */
    @Test
    fun addTrackTimeoutDoesNotPoisonRetry() = runTest {
        connect()
        // The default mock handler auto-replies to ADD_TRACK; remove it so we can
        // simulate the "server never responds" case that triggers the timeout.
        wsFactory.unregisterSignalRequestHandler(wsFactory.defaultSignalRequestHandler)

        // Use a SupervisorJob so timeout/cancellation in addTrack does not cancel the test scope.
        val supervisor = CoroutineScope(coroutineRule.dispatcher + SupervisorJob())
        try {
            val cid = TestData.LOCAL_TRACK_PUBLISHED.trackPublished.cid

            val firstPublish = supervisor.async {
                rtcEngine.addTrack(cid, "audio", LivekitModels.TrackType.AUDIO, stream = null)
            }
            runCurrent()

            // Push past the 20s AddTrack deadline without the server replying.
            testScheduler.advanceTimeBy(21_000)
            runCurrent()

            assertTrue("firstPublish should be completed", firstPublish.isCompleted)
            val firstFailure = firstPublish.getCompletionExceptionOrNull()
            assertTrue(
                "Expected TimeoutException, got $firstFailure",
                firstFailure is TimeoutException,
            )

            // Retry with the same cid — must not be rejected by the duplicate guard.
            val secondPublish = supervisor.async {
                rtcEngine.addTrack(cid, "audio", LivekitModels.TrackType.AUDIO, stream = null)
            }
            // runCurrent (not advanceUntilIdle): otherwise the new 20s deadline fires
            // before the simulated server response is delivered.
            runCurrent()

            if (secondPublish.isCompleted) {
                val syncFailure = secondPublish.getCompletionExceptionOrNull()
                assertFalse(
                    "Retry must not fail synchronously with DuplicateTrackException, got $syncFailure",
                    syncFailure is TrackException.DuplicateTrackException,
                )
            }

            // Server now replies for the retry; the second publish should resolve cleanly.
            simulateMessageFromServer(TestData.LOCAL_TRACK_PUBLISHED)
            runCurrent()

            assertTrue("secondPublish should be completed", secondPublish.isCompleted)
            val secondFailure = secondPublish.getCompletionExceptionOrNull()
            assertTrue("Retry should have succeeded, got $secondFailure", secondFailure == null)
            assertEquals(
                TestData.LOCAL_TRACK_PUBLISHED.trackPublished.track.sid,
                secondPublish.getCompleted().sid,
            )
        } finally {
            supervisor.cancel()
        }
    }

    /**
     * A caller that is already cancelled must not send its AddTrack: queued requests outlive a
     * closing session, so a later session could receive it.
     */
    @Test
    fun addTrackFromACancelledCallerSendsNothing() = runTest {
        connect()
        val supervisor = CoroutineScope(coroutineRule.dispatcher + SupervisorJob())
        try {
            val request = supervisor.launch {
                coroutineContext.job.cancel()
                rtcEngine.addTrack("cancelled_cid", "audio", LivekitModels.TrackType.AUDIO, stream = null)
            }
            request.join()

            assertTrue(request.isCancelled)
            val addTracks = (rtcEngine.client.queuedRequestsForTest() + wsFactory.ws.sentSignalRequests())
                .filter { it.hasAddTrack() }
            assertEquals(emptyList<LivekitRtc.SignalRequest>(), addTracks)
        } finally {
            supervisor.cancel()
        }
    }

    /**
     * Regression: caller cancellation of an in-flight addTrack must also clean up
     * the pendingTrackResolvers entry so the same cid can be retried.
     */
    @Test
    fun addTrackCallerCancellationDoesNotPoisonRetry() = runTest {
        connect()
        wsFactory.unregisterSignalRequestHandler(wsFactory.defaultSignalRequestHandler)

        val supervisor = CoroutineScope(coroutineRule.dispatcher + SupervisorJob())
        try {
            val cid = TestData.LOCAL_TRACK_PUBLISHED.trackPublished.cid

            val firstPublish = supervisor.async {
                rtcEngine.addTrack(cid, "audio", LivekitModels.TrackType.AUDIO, stream = null)
            }
            runCurrent()
            assertFalse("firstPublish should still be in-flight", firstPublish.isCompleted)

            firstPublish.cancel()
            runCurrent()
            assertTrue("firstPublish should be cancelled", firstPublish.isCancelled)

            val secondPublish = supervisor.async {
                rtcEngine.addTrack(cid, "audio", LivekitModels.TrackType.AUDIO, stream = null)
            }
            runCurrent()

            if (secondPublish.isCompleted) {
                val syncFailure = secondPublish.getCompletionExceptionOrNull()
                assertFalse(
                    "Retry must not fail synchronously with DuplicateTrackException, got $syncFailure",
                    syncFailure is TrackException.DuplicateTrackException,
                )
            }

            simulateMessageFromServer(TestData.LOCAL_TRACK_PUBLISHED)
            runCurrent()

            assertTrue("secondPublish should be completed", secondPublish.isCompleted)
            val secondFailure = secondPublish.getCompletionExceptionOrNull()
            assertTrue(
                "Retry after cancellation should have succeeded, got $secondFailure",
                secondFailure == null,
            )
        } finally {
            supervisor.cancel()
        }
    }

    /**
     * After a soft reconnect, the server reports [LivekitRtc.ReconnectResponse.lastMessageSeq]. The engine
     * drops buffered reliable payloads up to that sequence (inclusive) and re-sends the remainder on the
     * reliable data channel — see [RTCEngine.resendReliableMessagesForResume].
     */
    @Test
    fun softReconnectResendsBufferedReliableData() = runTest {
        room.setReconnectionType(ReconnectType.FORCE_SOFT_RECONNECT)

        val publisherOfferHandler: SignalRequestHandler = { request ->
            if (request.hasOffer()) {
                val answer = with(LivekitRtc.SignalResponse.newBuilder()) {
                    answer = with(LivekitRtc.SessionDescription.newBuilder()) {
                        sdp = "remote_answer"
                        type = "answer"
                        id = request.offer.id
                        build()
                    }
                    build()
                }
                wsFactory.receiveMessage(answer)
                true
            } else {
                false
            }
        }
        wsFactory.registerSignalRequestHandler(publisherOfferHandler)
        connect()

        val lastMessageSeq = TestData.RECONNECT.reconnect.lastMessageSeq
        val pubDataChannel =
            getPublisherPeerConnection().dataChannels[RTCEngine.RELIABLE_DATA_CHANNEL_LABEL] as MockDataChannel

        val payloads = listOf(byteArrayOf(1), byteArrayOf(2), byteArrayOf(3))
        for (payload in payloads) {
            assertTrue(room.localParticipant.publishData(payload).isSuccess)
        }
        assertEquals(3, pubDataChannel.sentBuffers.size)

        disconnectPeerConnection()
        testScheduler.advanceTimeBy(1000)
        wsFactory.listener.onOpen(wsFactory.ws, createOpenResponse(wsFactory.request))
        simulateMessageFromServer(TestData.RECONNECT)
        connectPeerConnection()

        advanceUntilIdle()

        val expectedResentSequences = listOf(1, 2, 3).filter { it > lastMessageSeq }
        assertEquals(3 + expectedResentSequences.size, pubDataChannel.sentBuffers.size)
        expectedResentSequences.forEachIndexed { index, sequence ->
            val packet = DataPacket.parseFrom(
                ByteString.copyFrom(pubDataChannel.sentBuffers[3 + index].data),
            )
            assertEquals(sequence, packet.sequence)
            assertTrue(
                packet.user.payload.toByteArray().contentEquals(byteArrayOf(sequence.toByte())),
            )
        }
    }
}
