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

package io.livekit.android.room.track

import io.livekit.android.room.DefaultsManager
import io.livekit.android.test.MockE2ETest
import io.livekit.android.test.mock.MockAudioStreamTrack
import io.livekit.android.test.mock.MockEglBase
import io.livekit.android.test.mock.MockRTCThreadToken
import io.livekit.android.test.mock.MockRtpReceiver
import io.livekit.android.test.mock.MockVideoCapturer
import io.livekit.android.test.mock.MockVideoStreamTrack
import io.livekit.android.test.mock.TestData
import io.livekit.android.test.mock.room.track.TestRemoteAudioTrackFactory
import io.livekit.android.test.mock.room.track.TestRemoteVideoTrackFactory
import io.livekit.android.test.mock.room.track.createMockLocalAudioTrack
import kotlinx.coroutines.ExperimentalCoroutinesApi
import livekit.org.webrtc.VideoSource
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Test
import org.junit.runner.RunWith
import org.mockito.Mockito.mock
import org.robolectric.RobolectricTestRunner

/**
 * Local tracks record their [Track.rtcTrackId] whenever their rtcTrack is assigned, so code that
 * needs the id later (metrics, SyncState, unpublish) makes no call into a track that may be
 * disposed by then.
 */
@ExperimentalCoroutinesApi
@RunWith(RobolectricTestRunner::class)
class TrackRtcTrackIdTest : MockE2ETest() {

    @Test
    fun localVideoTrackCachesTheIdAtConstruction() {
        val track = createLocalVideoTrack(MockVideoStreamTrack(id = "a"))

        assertEquals("a", track.rtcTrackId)
    }

    @Test
    fun cachedIdSurvivesDispose() {
        val rtcTrack = MockVideoStreamTrack(id = "a", strictDisposal = true)
        val track = createLocalVideoTrack(rtcTrack)

        rtcTrack.dispose()

        assertEquals("a", track.rtcTrackId)
        track.dispose()
        assertEquals("a", track.rtcTrackId)
    }

    /**
     * The assignment `restartTrack` makes when it swaps in a new track.
     */
    @Test
    fun cachedIdFollowsRtcTrackAssignment() {
        val track = createLocalVideoTrack(MockVideoStreamTrack(id = "a"))

        track.rtcTrack = MockVideoStreamTrack(id = "b")

        assertEquals("b", track.rtcTrackId)
    }

    /**
     * A track built on a disposed rtcTrack has no id to record, and building it does not throw.
     */
    @Test
    fun trackBuiltOnADisposedRtcTrackHasNoCachedId() {
        val rtcTrack = MockVideoStreamTrack(id = "a", strictDisposal = true).apply { dispose() }

        val track = createLocalVideoTrack(rtcTrack)

        assertNull(track.rtcTrackId)
    }

    @Test
    fun localAudioTrackCachesItsId() {
        val track = createMockLocalAudioTrack()

        assertEquals(TestData.LOCAL_TRACK_PUBLISHED.trackPublished.cid, track.rtcTrackId)
    }

    /**
     * A backup codec publishes the same track under its own sender, so it records the same id.
     */
    @Test
    fun backupCodecTrackInfoCarriesTheCachedId() {
        val rtcTrack = MockVideoStreamTrack(id = "a", strictDisposal = true)
        val track = createLocalVideoTrack(rtcTrack)
        rtcTrack.dispose()

        val info = track.addSimulcastTrack(VideoCodec.VP8, emptyList())

        assertEquals("a", info?.rtcTrackId)
    }

    /**
     * Nothing compares the ids of remote tracks, so they record none and their construction makes
     * no call into the receiver's track.
     */
    @Test
    fun remoteTracksDoNotCacheAnId() {
        val audio = MockAudioStreamTrack(id = "remote_audio")
        var audioIdCalls = 0
        audio.onId = { audioIdCalls++ }

        val remoteAudio = TestRemoteAudioTrackFactory.create(name = "", rtcTrack = audio, receiver = MockRtpReceiver.create())
        val remoteVideo = TestRemoteVideoTrackFactory(coroutineRule.dispatcher).create(
            name = "",
            rtcTrack = MockVideoStreamTrack(id = "remote_video"),
            autoManageVideo = false,
            receiver = MockRtpReceiver.create(),
        )

        assertNull(remoteAudio.rtcTrackId)
        assertNull(remoteVideo.rtcTrackId)
        assertEquals(0, audioIdCalls)
    }

    private fun createLocalVideoTrack(rtcTrack: MockVideoStreamTrack) = LocalVideoTrack(
        capturer = MockVideoCapturer(),
        source = mock(VideoSource::class.java),
        name = "",
        options = LocalVideoTrackOptions(
            isScreencast = false,
            deviceId = null,
            position = null,
            captureParams = VideoCaptureParameter(width = 1280, height = 720, maxFps = 30),
        ),
        rtcTrack = rtcTrack,
        peerConnectionFactory = component.peerConnectionFactory(),
        context = context,
        eglBase = MockEglBase(),
        defaultsManager = DefaultsManager(),
        trackFactory = mock(LocalVideoTrack.Factory::class.java),
        rtcThreadToken = MockRTCThreadToken(),
    )
}
