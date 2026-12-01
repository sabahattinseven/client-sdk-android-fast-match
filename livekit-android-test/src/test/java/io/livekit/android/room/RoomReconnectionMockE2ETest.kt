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

import io.livekit.android.events.RoomEvent
import io.livekit.android.room.track.DataPublishReliability
import io.livekit.android.room.track.RemoteTrackPublication
import io.livekit.android.room.track.Track
import io.livekit.android.test.MockE2ETest
import io.livekit.android.test.events.EventCollector
import io.livekit.android.test.mock.MockAudioStreamTrack
import io.livekit.android.test.mock.MockDataChannel
import io.livekit.android.test.mock.MockMediaStream
import io.livekit.android.test.mock.MockRtpReceiver
import io.livekit.android.test.mock.MockVideoStreamTrack
import io.livekit.android.test.mock.SignalRequestHandler
import io.livekit.android.test.mock.TestData
import io.livekit.android.test.mock.createMediaStreamId
import io.livekit.android.test.mock.room.track.createMockLocalAudioTrack
import io.livekit.android.test.util.parkedRepublishesForTest
import io.livekit.android.test.util.queuedRequestsForTest
import io.livekit.android.test.util.reconnectingJobForTest
import io.livekit.android.test.util.toPBByteString
import io.livekit.android.util.toOkioByteString
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.async
import kotlinx.coroutines.test.StandardTestDispatcher
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runCurrent
import livekit.LivekitRtc
import livekit.org.webrtc.PeerConnection
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner

/**
 * For tests that only target one reconnection type.
 *
 * Tests that cover all connection types should be put in [RoomReconnectionTypesMockE2ETest].
 */
@ExperimentalCoroutinesApi
@RunWith(RobolectricTestRunner::class)
class RoomReconnectionMockE2ETest : MockE2ETest() {

    @Test
    fun softReconnectSendsSyncState() = runTest {
        room.setReconnectionType(ReconnectType.FORCE_SOFT_RECONNECT)

        connect()

        wsFactory.listener.onMessage(
            wsFactory.ws,
            TestData.PARTICIPANT_JOIN.toOkioByteString(),
        )

        room.onAddTrack(
            MockRtpReceiver.create(),
            MockVideoStreamTrack(),
            arrayOf(
                MockMediaStream(
                    id = createMediaStreamId(
                        TestData.REMOTE_PARTICIPANT.sid,
                        TestData.REMOTE_VIDEO_TRACK.sid,
                    ),
                ),
            ),
        )

        advanceUntilIdle()

        disconnectPeerConnection()
        // Wait so that the reconnect job properly starts first.
        testScheduler.advanceTimeBy(1000)
        reconnectWebsocket()
        connectPeerConnection()

        testScheduler.advanceUntilIdle()
        val sentRequests = wsFactory.ws.sentRequests
        val sentSyncState = sentRequests.any { requestString ->
            val sentRequest = LivekitRtc.SignalRequest.newBuilder()
                .mergeFrom(requestString.toPBByteString())
                .build()

            // Should send zero since we auto subscribe and don't want to unsub from anything.
            assertEquals(0, sentRequest.syncState.subscription.participantTracksCount)
            return@any sentRequest.hasSyncState()
        }

        assertTrue(sentSyncState)
    }

    @Test
    fun softReconnectSendsSyncStatePreSubscribe() = runTest {
        room.setReconnectionType(ReconnectType.FORCE_SOFT_RECONNECT)

        connect()

        wsFactory.listener.onMessage(
            wsFactory.ws,
            TestData.PARTICIPANT_JOIN.toOkioByteString(),
        )

        advanceUntilIdle()

        disconnectPeerConnection()
        // Wait so that the reconnect job properly starts first.
        testScheduler.advanceTimeBy(1000)
        reconnectWebsocket()
        connectPeerConnection()

        testScheduler.advanceUntilIdle()
        val sentRequests = wsFactory.ws.sentRequests
        val sentSyncState = sentRequests.any { requestString ->
            val sentRequest = LivekitRtc.SignalRequest.newBuilder()
                .mergeFrom(requestString.toPBByteString())
                .build()

            // Should send zero since we auto subscribe and don't want to unsub from anything.
            assertEquals(0, sentRequest.syncState.subscription.participantTracksCount)
            return@any sentRequest.hasSyncState()
        }

        assertTrue(sentSyncState)
    }

    @Test
    fun softReconnectSendsSyncStateUnsub() = runTest {
        room.setReconnectionType(ReconnectType.FORCE_SOFT_RECONNECT)

        connect()

        wsFactory.listener.onMessage(
            wsFactory.ws,
            TestData.PARTICIPANT_JOIN.toOkioByteString(),
        )

        room.onAddTrack(
            MockRtpReceiver.create(),
            MockVideoStreamTrack(),
            arrayOf(
                MockMediaStream(
                    id = createMediaStreamId(
                        TestData.REMOTE_PARTICIPANT.sid,
                        TestData.REMOTE_VIDEO_TRACK.sid,
                    ),
                ),
            ),
        )

        advanceUntilIdle()

        val remoteTrackPub = room.remoteParticipants.values.first().getTrackPublication(Track.Source.CAMERA) as RemoteTrackPublication
        remoteTrackPub.setSubscribed(false)

        disconnectPeerConnection()
        // Wait so that the reconnect job properly starts first.
        testScheduler.advanceTimeBy(1000)
        reconnectWebsocket()
        connectPeerConnection()

        testScheduler.advanceUntilIdle()
        val sentRequests = wsFactory.ws.sentRequests
        val sentSyncState = sentRequests.any { requestString ->
            val sentRequest = LivekitRtc.SignalRequest.newBuilder()
                .mergeFrom(requestString.toPBByteString())
                .build()

            // Should include the track of the remote participant to unsubscribe.
            assertEquals(1, sentRequest.syncState.subscription.participantTracksCount)
            return@any sentRequest.hasSyncState()
        }

        assertTrue(sentSyncState)
    }

    @Test
    fun softReconnectResendsPackets() = runTest {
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

        for (i in 1..5) {
            assertTrue(room.localParticipant.publishData(ByteArray(i), reliability = DataPublishReliability.RELIABLE).isSuccess)
        }
        disconnectPeerConnection()
        // Wait so that the reconnect job properly starts first.
        testScheduler.advanceTimeBy(1000)
        reconnectWebsocket()
        connectPeerConnection()

        testScheduler.advanceUntilIdle()
        val pubPeerConnection = getPublisherPeerConnection()
        val pubDataChannel = pubPeerConnection.dataChannels[RTCEngine.RELIABLE_DATA_CHANNEL_LABEL] as MockDataChannel

        val expectedResentCount = (1..5).count { it > lastMessageSeq }
        assertEquals(5 + expectedResentCount, pubDataChannel.sentBuffers.size)
    }

    @Test
    fun softReconnectConfiguration() = runTest {
        room.setReconnectionType(ReconnectType.FORCE_SOFT_RECONNECT)
        connect()
        disconnectPeerConnection()
        // Wait so that the reconnect job properly starts first.
        testScheduler.advanceTimeBy(1000)
        reconnectWebsocket()
        connectPeerConnection()

        val rtcConfig = getSubscriberPeerConnection().rtcConfig
        assertEquals(PeerConnection.IceTransportsType.RELAY, rtcConfig.iceTransportsType)

        val sentIceServers = TestData.RECONNECT.reconnect.iceServersList
            .map { server -> server.toWebrtc() }
        assertEquals(sentIceServers, rtcConfig.iceServers)
    }

    /**
     * A resume keeps the session and its publisher, so a publish made while it runs goes ahead:
     * its AddTrack waits in the queue and is sent once the connection is back.
     */
    @Test
    fun publishDuringResumeIsSentOnceResumed() = runTest {
        room.setReconnectionType(ReconnectType.FORCE_SOFT_RECONNECT)
        connect()
        val engine = component.rtcEngine()
        disconnectPeerConnection()
        // Wait so that the reconnect job properly starts first.
        testScheduler.advanceTimeBy(1000)
        assertEquals(ConnectionState.RESUMING, engine.connectionState)

        val track = room.localParticipant.createAudioTrack()
        val cid = track.rtcTrack.id()
        val publish = async(StandardTestDispatcher(testScheduler)) {
            room.localParticipant.publishAudioTrack(track)
        }
        runCurrent()
        assertEquals(ConnectionState.RESUMING, engine.connectionState)
        assertFalse(publish.isCompleted)
        assertTrue(engine.client.queuedRequestsForTest().any { it.hasAddTrack() && it.addTrack.cid == cid })

        reconnectWebsocket()
        connectPeerConnection()
        advanceUntilIdle()

        assertTrue(publish.await())
        assertTrue(wsFactory.ws.sentSignalRequests().any { it.hasAddTrack() && it.addTrack.cid == cid })
    }

    /**
     * Engine callbacks that arrive after the room disconnected, from a transport or a reconnect
     * job still unwinding, must not bring the room back or touch its local participant.
     */
    @Test
    fun engineCallbacksAfterDisconnectChangeNothing() = runTest {
        connect()
        room.disconnect()
        val collector = EventCollector(room.events, coroutineRule.scope)

        room.onEngineConnected()
        room.onEngineReconnecting()
        room.onEngineReconnected()
        room.onFullReconnecting()

        assertEquals(Room.State.DISCONNECTED, room.state)
        assertNull(room.localParticipant.parkedRepublishesForTest())
        assertEquals(emptyList<RoomEvent>(), collector.stopCollecting())
    }

    @Test
    fun fullReconnectRepublishesTracks() = runTest {
        room.setReconnectionType(ReconnectType.FORCE_FULL_RECONNECT)
        connect()

        // publish track
        room.localParticipant.publishAudioTrack(
            track = createMockLocalAudioTrack(),
        )

        disconnectPeerConnection()
        // Wait so that the reconnect job properly starts first.
        testScheduler.advanceTimeBy(1000)
        reconnectWebsocket()
        connectPeerConnection()

        testScheduler.advanceUntilIdle()
        val sentRequests = wsFactory.ws.sentRequests
        val sentAddTrack = sentRequests.any { requestString ->
            val sentRequest = LivekitRtc.SignalRequest.newBuilder()
                .mergeFrom(requestString.toPBByteString())
                .build()

            return@any sentRequest.hasAddTrack()
        }

        println(sentRequests)
        assertTrue(sentAddTrack)
    }

    /**
     * A full reconnect tears the peer connections down and builds new ones: metrics stop before the
     * old ones go, and start again once the room is reconnected.
     */
    @Test
    fun metricsPauseAcrossAFullReconnect() = runTest {
        room.setReconnectionType(ReconnectType.FORCE_FULL_RECONNECT)
        room.enableMetrics = true
        connect()
        try {
            assertTrue(room.isCollectingMetrics)
            var collectingAtDispose: Boolean? = null
            getSubscriberPeerConnection().onDispose = { collectingAtDispose = room.isCollectingMetrics }

            disconnectPeerConnection()
            // Wait so that the reconnect job properly starts first.
            testScheduler.advanceTimeBy(1000)
            reconnectWebsocket()
            connectPeerConnection()
            // Never advanceUntilIdle while metrics run: their loop never ends.
            testScheduler.advanceTimeBy(2_000)
            testScheduler.runCurrent()

            assertEquals(false, collectingAtDispose)
            assertEquals(Room.State.CONNECTED, room.state)
            assertTrue(room.isCollectingMetrics)
        } finally {
            room.disconnect()
        }
    }

    private val publisherOfferHandler: SignalRequestHandler = { request ->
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

    private fun isQueuedMuteSent() = wsFactory.ws.sentSignalRequests().any { it.hasMute() && it.mute.sid == QUEUED_DURING_RESUME }

    /**
     * A resume lists every published track in its SyncState, including one the app disposed while
     * it was still published: building the SyncState makes no call into the track.
     */
    @Test
    fun resumeListsATrackTheAppDisposedInItsSyncState() = runTest {
        room.setReconnectionType(ReconnectType.FORCE_SOFT_RECONNECT)
        connect()
        val rtcTrack = MockAudioStreamTrack(id = "disposed_by_the_app", strictDisposal = true)
        assertTrue(room.localParticipant.publishAudioTrack(createMockLocalAudioTrack(mediaTrack = rtcTrack)))
        rtcTrack.dispose()

        disconnectPeerConnection()
        testScheduler.advanceTimeBy(1000)
        reconnectWebsocket()
        connectPeerConnection()
        advanceUntilIdle()

        val syncStates = wsFactory.ws.sentSignalRequests().filter { it.hasSyncState() }
        assertEquals(listOf(listOf("disposed_by_the_app")), syncStates.map { request -> request.syncState.publishTracksList.map { it.cid } })
        assertEquals(emptyList<Throwable>(), uncaughtRule.uncaught)
        assertEquals(Room.State.CONNECTED, room.state)
    }

    /**
     * A resumed session whose SyncState cannot be built has a stale server view. The attempt counts
     * as failed, and the next one rebuilds the session with a full reconnect.
     */
    @Test
    fun syncStateFailureOnResumeFallsBackToFullReconnect() = runTest {
        connect()
        val engine = component.rtcEngine()
        getSubscriberPeerConnection().localDescriptionError = IllegalStateException("PeerConnection has been disposed.")
        sdkFailures.expect("RTCEngine.resume")
        disconnectPeerConnection()
        testScheduler.advanceTimeBy(1000)
        assertEquals(ConnectionState.RESUMING, engine.connectionState)

        // The server resumes the session; building its SyncState fails.
        reconnectWebsocket()
        testScheduler.advanceTimeBy(1000)

        val reconnectParam = wsFactory.request.url.queryParameter(SignalClient.CONNECT_QUERY_RECONNECT)?.toIntOrNull() ?: 0
        assertEquals("the next attempt rejoins", 0, reconnectParam)
        reconnectWebsocket()
        connectPeerConnection()
        advanceUntilIdle()

        assertEquals(emptyList<Throwable>(), uncaughtRule.uncaught)
        assertEquals(ConnectionState.CONNECTED, engine.connectionState)
        assertEquals(Room.State.CONNECTED, room.state)
    }

    /**
     * Synchronizing a resumed session does not suspend, so a CancellationException out of it is never
     * the reconnect job's own cancellation: the attempt counts as failed, and the next one rebuilds the
     * session with a full reconnect, instead of the job ending with the session left resuming.
     */
    @Test
    fun cancellationOutOfResumeSyncFallsBackToFullReconnect() = runTest {
        connect()
        val engine = component.rtcEngine()
        val room = room
        engine.listener = object : RTCEngine.Listener by room {
            override fun onSignalConnected(isResume: Boolean) {
                if (isResume) {
                    throw CancellationException("Building the SyncState was cancelled")
                }
                room.onSignalConnected(isResume)
            }
        }
        sdkFailures.expect("RTCEngine.resume")
        disconnectPeerConnection()
        testScheduler.advanceTimeBy(1000)
        assertEquals(ConnectionState.RESUMING, engine.connectionState)

        // The server resumes the session; synchronizing it fails.
        reconnectWebsocket()
        testScheduler.advanceTimeBy(1000)

        val reconnectParam = wsFactory.request.url.queryParameter(SignalClient.CONNECT_QUERY_RECONNECT)?.toIntOrNull() ?: 0
        assertEquals("the next attempt rejoins", 0, reconnectParam)
        reconnectWebsocket()
        connectPeerConnection()
        advanceUntilIdle()

        assertEquals(emptyList<Throwable>(), uncaughtRule.uncaught)
        assertEquals(ConnectionState.CONNECTED, engine.connectionState)
        assertEquals(Room.State.CONNECTED, room.state)
    }

    /**
     * Replaying reliable data on a channel released underneath the resume fails that replay only:
     * the items stay buffered, and the resume completes.
     */
    @Test
    fun resendFailureOnResumeIsContained() = runTest {
        room.setReconnectionType(ReconnectType.FORCE_SOFT_RECONNECT)
        wsFactory.registerSignalRequestHandler(publisherOfferHandler)
        connect()
        // Sequence 2 is replayed: the server reports 1 as its last.
        for (i in 1..2) {
            assertTrue(room.localParticipant.publishData(ByteArray(i), reliability = DataPublishReliability.RELIABLE).isSuccess)
        }
        val reliable = getPublisherPeerConnection().dataChannels[RTCEngine.RELIABLE_DATA_CHANNEL_LABEL] as MockDataChannel
        reliable.onSend = { throw IllegalStateException("DataChannel has been disposed.") }
        disconnectPeerConnection()
        testScheduler.advanceTimeBy(1000)
        reconnectWebsocket()
        // Queued until the resumed connection is up.
        component.rtcEngine().client.sendMuteTrack(QUEUED_DURING_RESUME, true)

        connectPeerConnection()
        advanceUntilIdle()

        assertEquals(emptyList<Throwable>(), uncaughtRule.uncaught)
        assertEquals(ConnectionState.CONNECTED, component.rtcEngine().connectionState)
        assertTrue("the resume never completed", isQueuedMuteSent())
    }

    /**
     * A reconnect cancelled (by a close() or a switch) while it finishes leaves the session to its
     * new owner: it neither starts the request queue nor runs the post-reconnect work.
     */
    @Test
    fun reconnectCancelledAsItFinishesSkipsThePostReconnectWork() = runTest {
        room.setReconnectionType(ReconnectType.FORCE_SOFT_RECONNECT)
        wsFactory.registerSignalRequestHandler(publisherOfferHandler)
        connect()
        for (i in 1..2) {
            assertTrue(room.localParticipant.publishData(ByteArray(i), reliability = DataPublishReliability.RELIABLE).isSuccess)
        }
        val engine = component.rtcEngine()
        val room = room
        var postReconnects = 0
        engine.listener = object : RTCEngine.Listener by room {
            override suspend fun onPostReconnect(isFullReconnect: Boolean) {
                postReconnects++
                room.onPostReconnect(isFullReconnect)
            }
        }
        val reliable = getPublisherPeerConnection().dataChannels[RTCEngine.RELIABLE_DATA_CHANNEL_LABEL] as MockDataChannel
        reliable.onSend = {
            // The resume's replay, the last step before the attempt counts as reconnected.
            reliable.onSend = null
            checkNotNull(engine.reconnectingJobForTest()).cancel()
        }
        disconnectPeerConnection()
        testScheduler.advanceTimeBy(1000)
        reconnectWebsocket()
        engine.client.sendMuteTrack(QUEUED_DURING_RESUME, true)

        connectPeerConnection()
        advanceUntilIdle()

        assertEquals(0, postReconnects)
        assertFalse(isQueuedMuteSent())
    }

    private companion object {
        const val QUEUED_DURING_RESUME = "TR_queued_during_resume"
    }
}
