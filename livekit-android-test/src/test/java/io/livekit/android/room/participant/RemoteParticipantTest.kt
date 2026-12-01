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

package io.livekit.android.room.participant

import io.livekit.android.events.ParticipantEvent
import io.livekit.android.room.SignalClient
import io.livekit.android.room.track.RemoteVideoTrack
import io.livekit.android.room.track.TrackException
import io.livekit.android.room.track.TrackPublication
import io.livekit.android.test.BaseTest
import io.livekit.android.test.events.EventCollector
import io.livekit.android.test.events.FlowCollector
import io.livekit.android.test.mock.MockMediaStreamTrack
import io.livekit.android.test.mock.MockRtpReceiver
import io.livekit.android.test.mock.MockVideoStreamTrack
import io.livekit.android.test.mock.room.track.TestRemoteAudioTrackFactory
import io.livekit.android.test.mock.room.track.TestRemoteVideoTrackFactory
import io.livekit.android.util.flow
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runCurrent
import livekit.LivekitModels
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertSame
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.mockito.Mockito

@OptIn(ExperimentalCoroutinesApi::class)
class RemoteParticipantTest : BaseTest() {

    lateinit var signalClient: SignalClient
    lateinit var participant: RemoteParticipant

    @Before
    fun setup() {
        signalClient = Mockito.mock(SignalClient::class.java)
        participant = RemoteParticipant(
            sid = Participant.Sid("sid"),
            identity = null,
            signalClient = signalClient,
            ioDispatcher = coroutineRule.dispatcher,
            defaultDispatcher = coroutineRule.dispatcher,
            audioTrackFactory = TestRemoteAudioTrackFactory,
            videoTrackFactory = TestRemoteVideoTrackFactory(
                dispatcher = coroutineRule.dispatcher,
            ),
        )
    }

    @Test
    fun updateFromInfoAddsTrack() = runTest {
        val newTrackInfo = LivekitModels.ParticipantInfo.newBuilder(INFO)
            .addTracks(TRACK_INFO)
            .build()

        val collector = EventCollector(participant.events, coroutineRule.scope)
        participant.updateFromInfo(newTrackInfo)
        val events = collector.stopCollecting()

        assertEquals(1, participant.trackPublications.values.size)
        assertNotNull(participant.getTrackPublication(TRACK_INFO.sid))

        val publishes = events.filterIsInstance<ParticipantEvent.TrackPublished>()
        assertEquals(1, publishes.size)
    }

    @Test
    fun tracksFlow() = runTest {
        val newTrackInfo = LivekitModels.ParticipantInfo.newBuilder(INFO)
            .addTracks(TRACK_INFO)
            .build()

        val collector = FlowCollector(participant::trackPublications.flow, coroutineRule.scope)
        participant.updateFromInfo(newTrackInfo)

        val emissions = collector.stopCollecting()
        assertEquals(2, emissions.size)
        assertEquals(emptyMap<String, TrackPublication>(), emissions[0])
        assertEquals(1, emissions[1].size)
    }

    @Test
    fun audioTracksFlow() = runTest {
        val newTrackInfo = LivekitModels.ParticipantInfo.newBuilder(INFO)
            .addTracks(TRACK_INFO)
            .build()

        val collector = FlowCollector(participant::trackPublications.flow, coroutineRule.scope)
        participant.updateFromInfo(newTrackInfo)

        val emissions = collector.stopCollecting()
        assertEquals(2, emissions.size)
        assertEquals(emptyMap<String, TrackPublication>(), emissions[0])
        assertEquals(1, emissions[1].size)
    }

    @Test
    fun updateFromInfoRemovesTrack() {
        val newTrackInfo = LivekitModels.ParticipantInfo.newBuilder(INFO)
            .addTracks(TRACK_INFO)
            .build()

        participant.updateFromInfo(newTrackInfo)
        participant.updateFromInfo(INFO)

        assertEquals(0, participant.trackPublications.values.size)
        assertNull(participant.getTrackPublication(TRACK_INFO.sid))
    }

    @Test
    fun unpublishTrackRemoves() {
        val newTrackInfo = LivekitModels.ParticipantInfo.newBuilder(INFO)
            .addTracks(TRACK_INFO)
            .build()

        participant.updateFromInfo(newTrackInfo)
        participant.unpublishTrack(TRACK_INFO.sid)

        assertEquals(0, participant.trackPublications.values.size)
        assertNull(participant.getTrackPublication(TRACK_INFO.sid))
    }

    /**
     * Media that beats its publication is retried off the RTC thread. By then the subscriber
     * connection may have disposed the track: asking it anything (`kind()`) would throw.
     */
    @Test
    fun mediaRetryMakesNoNativeCallAndDropsADisposedTrack() = runTest {
        val rtcTrack = MockVideoStreamTrack(strictDisposal = true)
        participant.addSubscribedMediaTrack(rtcTrack, VIDEO_TRACK_INFO.sid, statsGetter = {}, receiver = MockRtpReceiver.create())
        // The connection that delivered it is torn down before the publication arrives.
        rtcTrack.dispose()
        participant.updateFromInfo(INFO.toBuilder().addTracks(VIDEO_TRACK_INFO).build())

        advanceTimeBy(5_000)
        runCurrent()

        assertEquals(0, rtcTrack.kindCalls)
        assertNull(participant.getTrackPublication(VIDEO_TRACK_INFO.sid)!!.track)
    }

    @Test
    fun mediaRetryAttachesALiveTrackWithoutAskingItsKind() = runTest {
        val rtcTrack = MockVideoStreamTrack(strictDisposal = true)
        participant.addSubscribedMediaTrack(rtcTrack, VIDEO_TRACK_INFO.sid, statsGetter = {}, receiver = MockRtpReceiver.create())
        participant.updateFromInfo(INFO.toBuilder().addTracks(VIDEO_TRACK_INFO).build())

        advanceTimeBy(5_000)
        runCurrent()

        val track = participant.getTrackPublication(VIDEO_TRACK_INFO.sid)!!.track
        assertTrue(track is RemoteVideoTrack)
        assertSame(rtcTrack, track!!.rtcTrack)
        assertEquals(0, rtcTrack.kindCalls)
    }

    @Test
    fun trackOfAnUnknownTypeIsReportedAsASubscriptionFailure() = runTest {
        participant.updateFromInfo(INFO.toBuilder().addTracks(TRACK_INFO).build())
        val collector = EventCollector(participant.events, coroutineRule.scope)

        // Neither an audio nor a video track. libwebrtc never delivers one, but nothing may throw for it.
        participant.addSubscribedMediaTrack(MockMediaStreamTrack(), TRACK_INFO.sid, statsGetter = {}, receiver = MockRtpReceiver.create())
        val events = collector.stopCollecting()

        assertNull(participant.getTrackPublication(TRACK_INFO.sid)!!.track)
        val failure = events.filterIsInstance<ParticipantEvent.TrackSubscriptionFailed>().single()
        assertEquals(TRACK_INFO.sid, failure.sid)
        assertTrue(failure.exception is TrackException.InvalidTrackTypeException)
    }

    companion object {
        val INFO = LivekitModels.ParticipantInfo.newBuilder()
            .setSid("sid")
            .setIdentity("identity")
            .setMetadata("metadata")
            .build()

        val TRACK_INFO = LivekitModels.TrackInfo.newBuilder()
            .setSid("sid")
            .setName("name")
            .setType(LivekitModels.TrackType.AUDIO)
            .setMuted(false)
            .build()

        val VIDEO_TRACK_INFO = LivekitModels.TrackInfo.newBuilder()
            .setSid("TR_video")
            .setName("video")
            .setType(LivekitModels.TrackType.VIDEO)
            .setMuted(false)
            .build()
    }
}
