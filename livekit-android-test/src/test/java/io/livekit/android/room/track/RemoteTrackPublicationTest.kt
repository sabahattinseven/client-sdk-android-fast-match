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

package io.livekit.android.room.track

import io.livekit.android.test.MockE2ETest
import io.livekit.android.test.mock.MockMediaStream
import io.livekit.android.test.mock.MockRtpReceiver
import io.livekit.android.test.mock.MockVideoStreamTrack
import io.livekit.android.test.mock.TestData
import io.livekit.android.test.mock.createMediaStreamId
import io.livekit.android.test.util.queuedRequestsForTest
import io.livekit.android.test.util.toPBByteString
import io.livekit.android.util.toOkioByteString
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runCurrent
import livekit.LivekitModels.VideoQuality
import livekit.LivekitRtc
import livekit.org.webrtc.VideoSink
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertSame
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner

@ExperimentalCoroutinesApi
@RunWith(RobolectricTestRunner::class)
class RemoteTrackPublicationTest : MockE2ETest() {

    @Test
    fun trackSetting() = runTest {
        room.adaptiveStream = false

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
        wsFactory.ws.clearRequests()

        val remoteVideoPub = room.remoteParticipants.values.first()
            .videoTrackPublications.first()
            .first as RemoteTrackPublication

        remoteVideoPub.setVideoQuality(io.livekit.android.room.track.VideoQuality.LOW)
        remoteVideoPub.setVideoFps(100)

        advanceUntilIdle()

        val lastRequest = LivekitRtc.SignalRequest.newBuilder()
            .mergeFrom(wsFactory.ws.sentRequests.last().toPBByteString())
            .build()

        assertTrue(lastRequest.hasTrackSetting())
        assertEquals(100, lastRequest.trackSetting.fps)
        assertEquals(VideoQuality.LOW, lastRequest.trackSetting.quality)
    }

    @Test
    fun subscriptionStatus() = runTest {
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
        wsFactory.ws.clearRequests()

        val remoteVideoPub = room.remoteParticipants.values.first()
            .videoTrackPublications.first()
            .first as RemoteTrackPublication

        assertEquals(RemoteTrackPublication.SubscriptionStatus.SUBSCRIBED, remoteVideoPub.subscriptionStatus)

        remoteVideoPub.setSubscribed(false)

        assertEquals(RemoteTrackPublication.SubscriptionStatus.UNSUBSCRIBED, remoteVideoPub.subscriptionStatus)

        val lastRequest = LivekitRtc.SignalRequest.newBuilder()
            .mergeFrom(wsFactory.ws.sentRequests.last().toPBByteString())
            .build()

        assertTrue(lastRequest.hasSubscription())
        assertFalse(lastRequest.subscription.subscribe)
        val trackList = lastRequest.subscription.trackSidsList
        assertEquals(1, trackList.size)
        assertEquals(TestData.REMOTE_VIDEO_TRACK.sid, trackList.first())
    }

    /**
     * An engine-first teardown (server Leave, a reconnect that gives up, a full reconnect) disposes
     * the subscriber connection, and with it the remote tracks, while the room still exposes them. A
     * settings update that was waiting must neither touch the dead track nor queue a request for the
     * next session.
     */
    @Test
    fun waitingSettingsDoNotTouchATrackDisposedWithItsConnection() = runTest {
        room.adaptiveStream = true // attaching an auto-managed video track schedules a settings update
        connect()
        simulateMessageFromServer(TestData.PARTICIPANT_JOIN)
        val rtcTrack = MockVideoStreamTrack(strictDisposal = true)
        addRemoteTrack(rtcTrack, TestData.REMOTE_PARTICIPANT.sid, TestData.REMOTE_VIDEO_TRACK.sid)
        assertTrue(remoteVideoPublication().isAutoManaged)
        val engine = component.rtcEngine()
        wsFactory.ws.clearRequests()

        engine.close()
        assertTrue(rtcTrack.isDisposed)
        advanceTimeBy(200)
        runCurrent()

        assertEquals(0, rtcTrack.setShouldReceiveCalls)
        assertTrue(wsFactory.ws.sentSignalRequests().none { it.hasTrackSetting() })
        assertTrue(engine.client.queuedRequestsForTest().none { it.hasTrackSetting() })
    }

    /**
     * Unpublishing removes the publication, so a settings update still waiting has nowhere to go.
     */
    @Test
    fun aPublicationRemovedWhileItsSettingsWaitSendsNothing() = runTest {
        room.adaptiveStream = true
        connect()
        simulateMessageFromServer(TestData.PARTICIPANT_JOIN)
        addRemoteTrack(MockVideoStreamTrack(), TestData.REMOTE_PARTICIPANT.sid, TestData.REMOTE_VIDEO_TRACK.sid)
        assertTrue(remoteVideoPublication().isAutoManaged)
        wsFactory.ws.clearRequests()

        simulateMessageFromServer(TestData.PARTICIPANT_DISCONNECT)
        assertTrue(room.remoteParticipants.isEmpty())
        advanceTimeBy(500)
        runCurrent()

        assertTrue(wsFactory.ws.sentSignalRequests().none { it.hasTrackSetting() })
        assertTrue(component.rtcEngine().client.queuedRequestsForTest().none { it.hasTrackSetting() })
    }

    /**
     * One failed settings update must not disable the later ones: the publication's scope used to
     * die with its first failure.
     */
    @Test
    fun failedSettingsUpdateDoesNotDisableLaterOnes() = runTest {
        room.adaptiveStream = false
        connect()
        simulateMessageFromServer(TestData.PARTICIPANT_JOIN)
        val rtcTrack = SettingsRefusingVideoTrack()
        addRemoteTrack(rtcTrack, TestData.REMOTE_PARTICIPANT.sid, TestData.REMOTE_VIDEO_TRACK.sid)
        val publication = remoteVideoPublication()
        assertSame(rtcTrack, publication.track?.rtcTrack)

        sdkFailures.expect("RemoteTrackPublication")
        publication.setVideoQuality(io.livekit.android.room.track.VideoQuality.LOW)
        advanceTimeBy(200)
        runCurrent()
        assertEquals(1, rtcTrack.refusedCalls)
        wsFactory.ws.clearRequests()

        publication.setVideoFps(15)
        advanceTimeBy(200)
        runCurrent()

        val trackSettings = wsFactory.ws.sentSignalRequests().filter { it.hasTrackSetting() }
        assertEquals(15, trackSettings.single().trackSetting.fps)
    }

    private fun remoteVideoPublication(): RemoteTrackPublication =
        room.remoteParticipants.values.first()
            .getTrackPublication(TestData.REMOTE_VIDEO_TRACK.sid)!!
}

/**
 * A remote video track whose first [setShouldReceive] call fails. Every method the SDK calls is
 * overridden, so no native code runs.
 */
private class SettingsRefusingVideoTrack : livekit.org.webrtc.VideoTrack(1L) {
    @Volatile
    var refusedCalls = 0
        private set

    @Volatile
    private var disposed = false

    override fun id(): String = "settings_refusing_video"
    override fun kind(): String = VIDEO_TRACK_KIND
    override fun enabled(): Boolean = true
    override fun setEnabled(enable: Boolean): Boolean = true
    override fun state(): State = State.LIVE
    override fun shouldReceive(): Boolean = true
    override fun setShouldReceive(shouldReceive: Boolean) {
        if (refusedCalls == 0) {
            refusedCalls++
            throw IllegalStateException("setShouldReceive failed")
        }
    }

    override fun addSink(sink: VideoSink) {}
    override fun removeSink(sink: VideoSink) {}
    override fun dispose() {
        disposed = true
    }

    override fun isDisposed(): Boolean = disposed
}
