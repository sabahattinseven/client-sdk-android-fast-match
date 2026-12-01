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

import android.net.Network
import io.livekit.android.events.DisconnectReason
import io.livekit.android.events.ParticipantEvent
import io.livekit.android.events.RoomEvent
import io.livekit.android.events.convert
import io.livekit.android.room.network.ReconnectContext
import io.livekit.android.room.network.ReconnectPolicy
import io.livekit.android.room.participant.ConnectionQuality
import io.livekit.android.room.participant.Participant
import io.livekit.android.room.track.Track
import io.livekit.android.test.MockE2ETest
import io.livekit.android.test.assert.assertIsClassList
import io.livekit.android.test.events.EventCollector
import io.livekit.android.test.events.FlowCollector
import io.livekit.android.test.mock.MockAudioStreamTrack
import io.livekit.android.test.mock.MockMediaStream
import io.livekit.android.test.mock.MockRtpReceiver
import io.livekit.android.test.mock.MockVideoStreamTrack
import io.livekit.android.test.mock.TestData
import io.livekit.android.test.mock.createMediaStreamId
import io.livekit.android.test.mock.room.track.createMockLocalAudioTrack
import io.livekit.android.util.flow
import io.livekit.android.util.toOkioByteString
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.flow.takeWhile
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runCurrent
import livekit.LivekitRtc
import org.junit.Assert
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertSame
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith
import org.mockito.Mockito
import org.robolectric.RobolectricTestRunner
import kotlin.concurrent.thread
import kotlin.time.Duration

@ExperimentalCoroutinesApi
@RunWith(RobolectricTestRunner::class)
class RoomMockE2ETest : MockE2ETest() {

    @Test
    fun connectTest() = runTest {
        val collector = FlowCollector(room::state.flow, coroutineRule.scope)
        connect()
        val events = collector.stopCollecting()
        assertEquals(3, events.size)
        assertEquals(Room.State.DISCONNECTED, events[0])
        assertEquals(Room.State.CONNECTING, events[1])
        assertEquals(Room.State.CONNECTED, events[2])
    }

    @Test
    fun connectEvent() = runTest {
        val collector = EventCollector(room.events, coroutineRule.scope)
        connect()
        val events = collector.stopCollecting()

        assertIsClassList(
            listOf(
                RoomEvent.Connected::class.java,
            ),
            events,
        )
    }

    @Test
    fun connectNoEventsWithRemoteParticipant() = runTest {
        val joinResponse = with(TestData.JOIN.toBuilder()) {
            join = with(TestData.JOIN.join.toBuilder()) {
                addOtherParticipants(TestData.REMOTE_PARTICIPANT)
                build()
            }
            build()
        }

        val collector = EventCollector(room.events, coroutineRule.scope)
        connect(joinResponse)
        val events = collector.stopCollecting()
        assertIsClassList(
            listOf(
                RoomEvent.Connected::class.java,
            ),
            events,
        )
    }

    @Test
    fun connectFailureProperlyContinues() = runTest {
        var didThrowException = false
        val job = coroutineRule.scope.launch {
            try {
                room.connect(
                    url = TestData.EXAMPLE_URL,
                    token = "",
                )
            } catch (e: Throwable) {
                didThrowException = true
            }
        }

        wsFactory.listener.onFailure(wsFactory.ws, Exception(), null)

        job.join()

        Assert.assertTrue(didThrowException)
    }

    @Test
    fun roomUpdateTest() = runTest {
        connect()
        val eventCollector = EventCollector(room.events, coroutineRule.scope)
        val roomUpdate = TestData.ROOM_UPDATE
        wsFactory.listener.onMessage(wsFactory.ws, TestData.ROOM_UPDATE.toOkioByteString())
        val events = eventCollector.stopCollecting()

        assertEquals(
            roomUpdate.roomUpdate.room.metadata,
            room.metadata,
        )
        assertEquals(
            roomUpdate.roomUpdate.room.activeRecording,
            room.isRecording,
        )
        assertIsClassList(
            listOf(
                RoomEvent.RoomMetadataChanged::class.java,
                RoomEvent.RecordingStatusChanged::class.java,
            ),
            events,
        )
    }

    @Test
    fun connectionQualityUpdateTest() = runTest {
        connect()
        val eventCollector = EventCollector(room.events, coroutineRule.scope)
        wsFactory.listener.onMessage(
            wsFactory.ws,
            TestData.CONNECTION_QUALITY.toOkioByteString(),
        )
        val events = eventCollector.stopCollecting()

        assertEquals(ConnectionQuality.EXCELLENT, room.localParticipant.connectionQuality)
        assertEquals(1, events.size)
        assertEquals(true, events[0] is RoomEvent.ConnectionQualityChanged)
    }

    @Test
    fun participantConnected() = runTest {
        connect()

        val eventCollector = EventCollector(room.events, coroutineRule.scope)
        simulateMessageFromServer(TestData.PARTICIPANT_JOIN)
        val events = eventCollector.stopCollecting()

        assertIsClassList(
            listOf(
                RoomEvent.ParticipantConnected::class.java,
                RoomEvent.TrackPublished::class.java,
                RoomEvent.TrackPublished::class.java,
            ),
            events,
        )
    }

    @Test
    fun participantConnectedWithMalformedAgentAttributes() = runTest {
        connect()

        val participantJoin = with(TestData.PARTICIPANT_JOIN.toBuilder()) {
            update = with(update.toBuilder()) {
                setParticipants(
                    0,
                    TestData.REMOTE_PARTICIPANT.toBuilder()
                        .putAttributes("lk.agent.inputs", "not json")
                        .build(),
                )
                build()
            }
            build()
        }
        simulateMessageFromServer(participantJoin)

        assertNotNull(room.getParticipantBySid(TestData.REMOTE_PARTICIPANT.sid))
    }

    @Test
    fun participantSubscribesRemoteTrack() = runTest {
        connect()

        simulateMessageFromServer(TestData.PARTICIPANT_JOIN)
        val remoteParticipant = room.getParticipantBySid(TestData.REMOTE_PARTICIPANT.sid)!!
        val eventCollector = EventCollector(room.events, coroutineRule.scope)
        val participantEventsCollector = EventCollector(remoteParticipant.events, coroutineRule.scope)
        room.onAddTrack(
            MockRtpReceiver.create(),
            MockAudioStreamTrack(),
            arrayOf(
                MockMediaStream(
                    id = createMediaStreamId(
                        TestData.REMOTE_PARTICIPANT.sid,
                        TestData.REMOTE_AUDIO_TRACK.sid,
                    ),
                ),
            ),
        )
        val events = eventCollector.stopCollecting()
        val participantEvents = participantEventsCollector.stopCollecting()

        assertIsClassList(
            listOf(RoomEvent.TrackSubscribed::class.java),
            events,
        )

        assertIsClassList(
            listOf(ParticipantEvent.TrackSubscribed::class.java),
            participantEvents,
        )

        val micPub = remoteParticipant.getTrackPublication(Track.Source.MICROPHONE)
        assertNotNull(micPub)
        assertNotNull(micPub?.track)
    }

    @Test
    fun repeatedAddTrackSubscribesRemoteTrackOnce() = runTest {
        connect()

        simulateMessageFromServer(TestData.PARTICIPANT_JOIN)
        val remoteParticipant = room.getParticipantBySid(TestData.REMOTE_PARTICIPANT.sid)!!
        val receiver = MockRtpReceiver.create()
        val mediaTrack = MockAudioStreamTrack()
        val streams = arrayOf(
            MockMediaStream(
                id = createMediaStreamId(
                    TestData.REMOTE_PARTICIPANT.sid,
                    TestData.REMOTE_AUDIO_TRACK.sid,
                ),
            ),
        )
        val eventCollector = EventCollector(room.events, coroutineRule.scope)
        room.onAddTrack(receiver, mediaTrack, streams)
        val subscribedTrack = remoteParticipant.getTrackPublication(Track.Source.MICROPHONE)?.track
        room.onAddTrack(receiver, mediaTrack, streams)
        val events = eventCollector.stopCollecting()

        assertIsClassList(
            listOf(RoomEvent.TrackSubscribed::class.java),
            events,
        )
        assertNotNull(subscribedTrack)
        assertSame(subscribedTrack, remoteParticipant.getTrackPublication(Track.Source.MICROPHONE)?.track)
    }

    @Test
    fun participantDisconnected() = runTest {
        connect()
        wsFactory.listener.onMessage(
            wsFactory.ws,
            TestData.PARTICIPANT_JOIN.toOkioByteString(),
        )

        val eventCollector = EventCollector(room.events, coroutineRule.scope)
        wsFactory.listener.onMessage(
            wsFactory.ws,
            TestData.PARTICIPANT_DISCONNECT.toOkioByteString(),
        )
        val events = eventCollector.stopCollecting()

        assertIsClassList(
            listOf(
                RoomEvent.TrackUnpublished::class.java,
                RoomEvent.TrackUnpublished::class.java,
                RoomEvent.ParticipantDisconnected::class.java,
            ),
            events,
        )
    }

    @Test
    fun onActiveSpeakersChanged() = runTest {
        connect()

        val eventCollector = EventCollector(room.events, coroutineRule.scope)
        wsFactory.listener.onMessage(
            wsFactory.ws,
            TestData.ACTIVE_SPEAKER_UPDATE.toOkioByteString(),
        )
        val events = eventCollector.stopCollecting()

        assertEquals(1, events.size)
        assertEquals(true, events[0] is RoomEvent.ActiveSpeakersChanged)
    }

    @Test
    fun trackStreamStateChanged() = runTest {
        connect()

        wsFactory.listener.onMessage(
            wsFactory.ws,
            TestData.PARTICIPANT_JOIN.toOkioByteString(),
        )

        // We intentionally don't emit if the track isn't subscribed, so need to
        // add track.
        room.onAddTrack(
            receiver = MockRtpReceiver.create(),
            track = MockAudioStreamTrack(),
            arrayOf(
                MockMediaStream(
                    id = createMediaStreamId(
                        TestData.REMOTE_PARTICIPANT.sid,
                        TestData.REMOTE_AUDIO_TRACK.sid,
                    ),
                ),
            ),
        )
        val eventCollector = EventCollector(room.events, coroutineRule.scope)
        wsFactory.listener.onMessage(
            wsFactory.ws,
            TestData.STREAM_STATE_UPDATE.toOkioByteString(),
        )
        val events = eventCollector.stopCollecting()

        assertEquals(1, events.size)
        assertEquals(true, events[0] is RoomEvent.TrackStreamStateChanged)

        val event = events[0] as RoomEvent.TrackStreamStateChanged
        assertEquals(Track.StreamState.ACTIVE, event.streamState)
    }

    @Test
    fun trackSubscriptionPermissionChanged() = runTest {
        connect()

        wsFactory.listener.onMessage(
            wsFactory.ws,
            TestData.PARTICIPANT_JOIN.toOkioByteString(),
        )
        room.onAddTrack(
            MockRtpReceiver.create(),
            MockAudioStreamTrack(),
            arrayOf(
                MockMediaStream(
                    id = createMediaStreamId(
                        TestData.REMOTE_PARTICIPANT.sid,
                        TestData.REMOTE_AUDIO_TRACK.sid,
                    ),
                ),
            ),
        )
        val eventCollector = EventCollector(room.events, coroutineRule.scope)
        wsFactory.listener.onMessage(
            wsFactory.ws,
            TestData.SUBSCRIPTION_PERMISSION_UPDATE.toOkioByteString(),
        )
        val events = eventCollector.stopCollecting()

        assertEquals(1, events.size)
        assertEquals(true, events[0] is RoomEvent.TrackSubscriptionPermissionChanged)

        val event = events[0] as RoomEvent.TrackSubscriptionPermissionChanged
        assertEquals(TestData.REMOTE_PARTICIPANT.sid, event.participant.sid.value)
        assertEquals(TestData.REMOTE_AUDIO_TRACK.sid, event.trackPublication.sid)
        assertEquals(false, event.subscriptionAllowed)
    }

    @Test
    fun onConnectionAvailableWillReconnect() = runTest {
        connect()
        val engine = component.rtcEngine()
        val eventCollector = FlowCollector(engine::connectionState.flow, coroutineRule.scope)
        val network = Mockito.mock(Network::class.java)

        val networkCallbackRegistry = component.networkCallbackRegistry()

        networkCallbackRegistry.networkCallbacks.forEach { callback ->
            callback.onLost(network)
        }
        networkCallbackRegistry.networkCallbacks.forEach { callback ->
            callback.onAvailable(network)
        }

        coroutineRule.dispatcher.scheduler.advanceTimeBy(1000)
        wsFactory.listener.onOpen(wsFactory.ws, createOpenResponse(wsFactory.request))
        simulateMessageFromServer(TestData.RECONNECT)

        val events = eventCollector.stopCollecting()

        assertEquals(
            listOf(
                ConnectionState.CONNECTED,
                ConnectionState.RESUMING,
                ConnectionState.CONNECTED,
            ),
            events,
        )
    }

    @Test
    fun leave() = runTest {
        connect()
        val eventCollector = EventCollector(room.events, coroutineRule.scope)
        wsFactory.listener.onMessage(
            wsFactory.ws,
            TestData.LEAVE.toOkioByteString(),
        )
        val events = eventCollector.stopCollecting()

        assertEquals(1, events.size)
        assertEquals(true, events[0] is RoomEvent.Disconnected)
    }

    @Test
    fun disconnectCleansLocalParticipant() = runTest {
        connect()

        room.localParticipant.publishAudioTrack(
            track = createMockLocalAudioTrack(),
        )

        val eventCollector = EventCollector(room.events, coroutineRule.scope)

        wsFactory.listener.onMessage(
            wsFactory.ws,
            TestData.LEAVE.toOkioByteString(),
        )
        room.disconnect()
        val events = eventCollector.stopCollecting()

        assertEquals(2, events.size)
        assertEquals(true, events[0] is RoomEvent.TrackUnpublished)
        assertEquals(true, events[1] is RoomEvent.Disconnected)
    }

    /**
     *
     */
    @Test
    fun disconnectWithTracks() = runTest {
        connect()

        val differentThread = CoroutineScope(Dispatchers.IO + SupervisorJob())
        wsFactory.registerSignalRequestHandler {
            if (it.hasLeave()) {
                differentThread.launch {
                    val leaveResponse = with(LivekitRtc.SignalResponse.newBuilder()) {
                        leave = with(LivekitRtc.LeaveRequest.newBuilder()) {
                            canReconnect = false
                            reason = livekit.LivekitModels.DisconnectReason.CLIENT_INITIATED
                            build()
                        }
                        build()
                    }
                    wsFactory.receiveMessage(leaveResponse)
                }
                return@registerSignalRequestHandler true
            }
            return@registerSignalRequestHandler false
        }
        room.localParticipant.publishAudioTrack(
            track = createMockLocalAudioTrack(),
        )

        val eventCollector = EventCollector(room.events, coroutineRule.scope)
        room.disconnect()
        val events = eventCollector.stopCollecting()

        assertEquals(2, events.size)
        assertEquals(true, events[0] is RoomEvent.TrackUnpublished)
        assertEquals(true, events[1] is RoomEvent.Disconnected)
    }

    @Test
    fun disconnectCleansUpParticipants() = runTest {
        connect()

        room.onUpdateParticipants(TestData.PARTICIPANT_JOIN.update.participantsList)
        room.onAddTrack(
            MockRtpReceiver.create(),
            MockAudioStreamTrack(),
            arrayOf(
                MockMediaStream(
                    id = createMediaStreamId(
                        TestData.REMOTE_PARTICIPANT.sid,
                        TestData.REMOTE_AUDIO_TRACK.sid,
                    ),
                ),
            ),
        )

        val eventCollector = EventCollector(room.events, coroutineRule.scope)
        room.onEngineDisconnected(DisconnectReason.CLIENT_INITIATED)
        val events = eventCollector.stopCollecting()

        assertIsClassList(
            listOf(
                RoomEvent.TrackUnsubscribed::class.java,
                RoomEvent.TrackUnpublished::class.java,
                RoomEvent.TrackUnpublished::class.java,
                RoomEvent.ParticipantDisconnected::class.java,
                RoomEvent.Disconnected::class.java,
            ),
            events,
        )
        Assert.assertTrue(room.remoteParticipants.isEmpty())
    }

    @Test
    fun serverDisconnectReason() = runTest {
        connect()

        val eventCollector = EventCollector(room.events, coroutineRule.scope)
        wsFactory.listener.onMessage(wsFactory.ws, TestData.LEAVE.toOkioByteString())
        val events = eventCollector.stopCollecting()
        assertEquals(1, events.size)
        assertEquals(true, events[0] is RoomEvent.Disconnected)
        assertEquals(TestData.LEAVE.leave.reason.convert(), (events[0] as RoomEvent.Disconnected).reason)
    }

    @Test
    fun clientDisconnectReason() = runTest {
        connect()

        val eventCollector = EventCollector(room.events, coroutineRule.scope)
        room.disconnect()
        val events = eventCollector.stopCollecting()
        assertEquals(1, events.size)
        assertEquals(true, events[0] is RoomEvent.Disconnected)
        assertEquals(DisconnectReason.CLIENT_INITIATED, (events[0] as RoomEvent.Disconnected).reason)
    }

    @Test
    fun connectAfterDisconnect() = runTest {
        connect()
        room.disconnect()
        connect()
        assertEquals(room.state, Room.State.CONNECTED)
    }

    /**
     * The engine can only be closed once its join has returned. A disconnect that lands
     * before that must still leave nothing behind for a late join response to bring to life.
     */
    @Test
    fun disconnectDuringConnectLeavesNoSessionBehind() = runTest {
        val job = coroutineRule.scope.launch {
            runCatching { room.connect(url = TestData.EXAMPLE_URL, token = "token") }
        }
        room::state.flow.takeWhile { it != Room.State.CONNECTING }.collect()
        val abandonedSocket = wsFactory.ws

        room.disconnect()
        job.join()

        assertTrue(abandonedSocket.isClosed)
        // The join response of the abandoned attempt arrives late.
        wsFactory.listener.onOpen(abandonedSocket, createOpenResponse(wsFactory.request))
        wsFactory.listener.onMessage(abandonedSocket, TestData.JOIN.toOkioByteString())
        advanceUntilIdle()
        assertEquals(Room.State.DISCONNECTED, room.state)

        // And the room connects normally afterwards.
        connect()
        assertEquals(Room.State.CONNECTED, room.state)
    }

    /**
     * Media for a track whose publication never arrives is retried for a while, then reported. The
     * guard for [mediaRetryForADepartedParticipantReportsNothing].
     */
    @Test
    fun mediaForATrackThatIsNeverPublishedIsReported() = runTest {
        connect()
        simulateMessageFromServer(TestData.PARTICIPANT_JOIN)
        val collector = EventCollector(room.events, coroutineRule.scope)
        addRemoteTrack(MockVideoStreamTrack(), TestData.REMOTE_PARTICIPANT.sid, NEVER_PUBLISHED_TRACK_SID)

        advanceTimeBy(5_000)
        runCurrent()

        val failures = collector.stopCollecting().filterIsInstance<RoomEvent.TrackSubscriptionFailed>()
        assertEquals(NEVER_PUBLISHED_TRACK_SID, failures.single().sid)
    }

    /**
     * A participant that left takes its media retries with it: a failure reported seconds later
     * would land in whatever session the room is in by then.
     */
    @Test
    fun mediaRetryForADepartedParticipantReportsNothing() = runTest {
        connect()
        simulateMessageFromServer(TestData.PARTICIPANT_JOIN)
        val collector = EventCollector(room.events, coroutineRule.scope)
        addRemoteTrack(MockVideoStreamTrack(), TestData.REMOTE_PARTICIPANT.sid, NEVER_PUBLISHED_TRACK_SID)

        simulateMessageFromServer(TestData.PARTICIPANT_DISCONNECT)
        advanceTimeBy(5_000)
        runCurrent()

        val events = collector.stopCollecting()
        assertTrue(events.any { it is RoomEvent.ParticipantDisconnected })
        assertTrue(events.none { it is RoomEvent.TrackSubscriptionFailed })
    }

    /**
     * The signal connection outlives the room's remote cleanup: the engine closes it later in the
     * teardown. A participant update handled in between must not create a participant on the
     * disconnected room, where it would survive into the next session.
     */
    @Test
    fun aParticipantUpdateDuringTeardownLeavesNoGhost() = runTest {
        connect()
        simulateMessageFromServer(TestData.PARTICIPANT_JOIN)
        // No Leave reply from the server: the engine then closes inside the room's teardown.
        wsFactory.registerSignalRequestHandler { it.hasLeave() }
        var updatedDuringTeardown = false
        getPublisherPeerConnection().onDispose = {
            room.onUpdateParticipants(listOf(TestData.REMOTE_PARTICIPANT_B))
            updatedDuringTeardown = true
        }

        room.disconnect()

        assertTrue(updatedDuringTeardown)
        assertEquals(Room.State.DISCONNECTED, room.state)
        assertTrue(room.remoteParticipants.isEmpty())
        assertNull(room.getParticipantBySid(TestData.REMOTE_PARTICIPANT_B.sid))

        connect()
        assertTrue(room.remoteParticipants.isEmpty())
    }

    /**
     * Two removals of one participant at once (the room's teardown, a full reconnect, a DISCONNECTED
     * update) report it once. Here the second removal runs while the first is still unpublishing the
     * participant's tracks.
     */
    @Test
    fun aParticipantRemovedAgainWhileItIsBeingRemovedIsReportedOnce() = runTest {
        connect()
        simulateMessageFromServer(TestData.PARTICIPANT_JOIN)
        var removedAgain = false
        val rtcTrack = StopHookAudioTrack {
            if (!removedAgain) {
                removedAgain = true
                room.onUpdateParticipants(TestData.PARTICIPANT_DISCONNECT.update.participantsList)
            }
        }
        addRemoteTrack(rtcTrack, TestData.REMOTE_PARTICIPANT.sid, TestData.REMOTE_AUDIO_TRACK.sid)
        val collector = EventCollector(room.events, coroutineRule.scope)

        simulateMessageFromServer(TestData.PARTICIPANT_DISCONNECT)
        val events = collector.stopCollecting()

        assertTrue(removedAgain)
        assertEquals(1, events.count { it is RoomEvent.ParticipantDisconnected })
        assertTrue(room.remoteParticipants.isEmpty())
    }

    /**
     * A participant that joins while another one is being removed is kept.
     */
    @Test
    fun aParticipantJoiningWhileAnotherIsRemovedIsKept() = runTest {
        connect()
        simulateMessageFromServer(TestData.PARTICIPANT_JOIN)
        var joined = false
        val rtcTrack = StopHookAudioTrack {
            if (!joined) {
                joined = true
                room.onUpdateParticipants(listOf(TestData.REMOTE_PARTICIPANT_B))
            }
        }
        addRemoteTrack(rtcTrack, TestData.REMOTE_PARTICIPANT.sid, TestData.REMOTE_AUDIO_TRACK.sid)

        simulateMessageFromServer(TestData.PARTICIPANT_DISCONNECT)

        assertTrue(joined)
        assertEquals(
            setOf(Participant.Identity(TestData.REMOTE_PARTICIPANT_B.identity)),
            room.remoteParticipants.keys,
        )
    }

    /**
     * The room stops forwarding the events of a participant that left.
     */
    @Test
    fun aDepartedParticipantsEventsAreNotForwarded() = runTest {
        connect()
        simulateMessageFromServer(TestData.PARTICIPANT_JOIN)
        val departed = room.remoteParticipants.values.single()
        simulateMessageFromServer(TestData.PARTICIPANT_DISCONNECT)
        assertTrue(room.remoteParticipants.isEmpty())
        val participantEvents = EventCollector(departed.events, coroutineRule.scope)
        val roomEvents = EventCollector(room.events, coroutineRule.scope)

        departed.updateFromInfo(
            TestData.REMOTE_PARTICIPANT.toBuilder()
                .clearTracks()
                .setMetadata("changed_after_leaving")
                .build(),
        )

        assertTrue(participantEvents.stopCollecting().any { it is ParticipantEvent.MetadataChanged })
        assertTrue(roomEvents.stopCollecting().none { it is RoomEvent.ParticipantMetadataChanged })
    }

    /**
     * The engine closes the session itself on a server Leave, before the room tears down: metrics,
     * which read stats from the peer connections and send on their data channel, stop before the
     * connections go.
     */
    @Test
    fun metricsStopBeforeTheTransportGoesDownOnServerLeave() = runTest {
        room.enableMetrics = true
        connect()
        assertTrue(room.isCollectingMetrics)
        var collectingAtDispose: Boolean? = null
        getSubscriberPeerConnection().onDispose = { collectingAtDispose = room.isCollectingMetrics }

        simulateMessageFromServer(TestData.LEAVE)

        assertEquals(false, collectingAtDispose)
        assertEquals(Room.State.DISCONNECTED, room.state)
    }

    /**
     * Same when a reconnect gives up: the engine closes the session before the room tears down.
     */
    @Test
    fun metricsStopBeforeTheTransportGoesDownWhenReconnectGivesUp() = runTest {
        room.enableMetrics = true
        connect()
        room.reconnectPolicy = object : ReconnectPolicy {
            override fun getNextRetryDelay(context: ReconnectContext): Duration? = null
        }
        assertTrue(room.isCollectingMetrics)
        var collectingAtDispose: Boolean? = null
        getSubscriberPeerConnection().onDispose = { collectingAtDispose = room.isCollectingMetrics }

        // The reconnect job runs on this thread and gives up at once.
        val reconnecting = thread(name = "reconnect-runner") { disconnectPeerConnection() }
        reconnecting.join(5_000)

        assertFalse(reconnecting.isAlive)
        assertEquals(false, collectingAtDispose)
        assertEquals(Room.State.DISCONNECTED, room.state)
    }

    companion object {
        private const val NEVER_PUBLISHED_TRACK_SID = "TR_never_published"
    }
}

/**
 * A remote audio track that runs [onStop] when the SDK disables it, as unpublishing it does. Every
 * method the SDK calls is overridden, so no native code runs.
 */
private class StopHookAudioTrack(private val onStop: () -> Unit) : livekit.org.webrtc.AudioTrack(1L) {
    @Volatile
    private var enabled = true

    override fun id(): String = "stop_hook_audio"
    override fun kind(): String = AUDIO_TRACK_KIND
    override fun enabled(): Boolean = enabled
    override fun setEnabled(enable: Boolean): Boolean {
        enabled = enable
        if (!enable) {
            onStop()
        }
        return true
    }

    override fun state(): State = State.LIVE
    override fun setVolume(volume: Double) {}
    override fun dispose() {}
    override fun isDisposed(): Boolean = false
}
