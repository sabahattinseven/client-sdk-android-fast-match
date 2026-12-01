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

package io.livekit.android.test.mock

import io.livekit.android.room.track.LocalAudioTrackOptions
import io.livekit.android.test.BaseTest
import io.livekit.android.test.mock.audio.FakeAudioRecordPrewarmer
import io.livekit.android.test.util.awaitBounded
import livekit.org.webrtc.MediaStreamTrack
import livekit.org.webrtc.PeerConnection
import livekit.org.webrtc.RTCStatsCollectorCallback
import livekit.org.webrtc.RTCStatsReport
import livekit.org.webrtc.RtpSender
import livekit.org.webrtc.RtpTransceiver
import livekit.org.webrtc.SdpObserver
import livekit.org.webrtc.SessionDescription
import livekit.org.webrtc.VideoSink
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertSame
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test
import org.mockito.Mockito.mock
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import kotlin.concurrent.thread

/**
 * The harness behaves as the tests that rely on it assume.
 */
class MockHarnessTest : BaseTest() {

    private fun createPeerConnection() = MockPeerConnection(PeerConnection.RTCConfiguration(emptyList()), null)

    private fun assertDisposedTrackThrows(call: () -> Unit) {
        val error = assertThrows(IllegalStateException::class.java) { call() }
        assertEquals(DISPOSED_TRACK_MESSAGE, error.message)
    }

    @Test
    fun strictVideoTrackFailsLikeADisposedLibwebrtcTrack() {
        val track = MockVideoStreamTrack(id = "video", strictDisposal = true)
        val sink = VideoSink { }
        track.addSink(sink)

        track.dispose()

        assertTrue(track.isDisposed)
        assertDisposedTrackThrows { track.id() }
        assertDisposedTrackThrows { track.kind() }
        assertDisposedTrackThrows { track.enabled() }
        assertDisposedTrackThrows { track.setEnabled(false) }
        assertDisposedTrackThrows { track.state() }
        assertDisposedTrackThrows { track.shouldReceive() }
        assertDisposedTrackThrows { track.setShouldReceive(false) }
        assertDisposedTrackThrows { track.addSink(sink) }
        assertDisposedTrackThrows { track.dispose() }
        track.removeSink(sink)
        assertEquals(1, track.kindCalls)
        assertEquals(1, track.setShouldReceiveCalls)
    }

    @Test
    fun defaultVideoTrackKeepsWorkingAfterDispose() {
        val track = MockVideoStreamTrack(id = "video")

        track.dispose()
        track.dispose()

        assertTrue(track.disposed)
        assertFalse(track.isDisposed)
        assertEquals("video", track.id())
    }

    @Test
    fun strictAudioTrackFailsLikeADisposedLibwebrtcTrack() {
        val track = MockAudioStreamTrack(id = "audio", strictDisposal = true)

        track.dispose()

        assertTrue(track.isDisposed)
        assertDisposedTrackThrows { track.id() }
        assertDisposedTrackThrows { track.kind() }
        assertDisposedTrackThrows { track.enabled() }
        assertDisposedTrackThrows { track.setEnabled(false) }
        assertDisposedTrackThrows { track.state() }
        assertDisposedTrackThrows { track.setVolume(1.0) }
        assertDisposedTrackThrows { track.dispose() }
    }

    @Test
    fun defaultAudioTrackStillRefusesASecondDispose() {
        val track = MockAudioStreamTrack(id = "audio")

        track.dispose()

        assertEquals("audio", track.id())
        assertEquals("already disposed", assertThrows(IllegalStateException::class.java) { track.dispose() }.message)
    }

    @Test
    fun audioTrackRunsItsIdHookFirst() {
        val track = MockAudioStreamTrack(id = "audio", strictDisposal = true)
        track.onId = { track.dispose() }

        assertDisposedTrackThrows { track.id() }
    }

    @Test
    fun strictMediaStreamTrackFailsLikeADisposedLibwebrtcTrack() {
        val track = MockMediaStreamTrack(id = "media", strictDisposal = true)

        track.dispose()

        assertTrue(track.isDisposed)
        assertDisposedTrackThrows { track.id() }
        assertDisposedTrackThrows { track.kind() }
        assertDisposedTrackThrows { track.dispose() }
        assertEquals(1, track.kindCalls)
    }

    @Test
    fun senderKeepsALiveCopyOfItsTrack() {
        val peerConnection = createPeerConnection()
        val track = MockAudioStreamTrack(id = "audio", strictDisposal = true)
        val transceiver = peerConnection.addTransceiver(
            track,
            RtpTransceiver.RtpTransceiverInit(RtpTransceiver.RtpTransceiverDirection.SEND_ONLY),
        )

        track.dispose()

        assertEquals(MediaStreamTrack.MediaType.MEDIA_TYPE_AUDIO, transceiver.mediaType)
        assertEquals("audio", transceiver.sender.track()!!.id())
        assertEquals(0, track.kindCalls)
    }

    @Test
    fun sendersAreReportedOnlyWhenAsked() {
        val peerConnection = createPeerConnection()
        val transceiver = peerConnection.addTransceiver(MockVideoStreamTrack())

        assertEquals(emptyList<RtpSender>(), peerConnection.senders)
        peerConnection.reportSenders = true
        assertEquals(listOf(transceiver.sender), peerConnection.senders)
        peerConnection.removeTrack(transceiver.sender)
        assertEquals(1, peerConnection.removeTrackCount.get())
    }

    @Test
    fun injectedErrorsAreThrown() {
        val peerConnection = createPeerConnection()
        val error = IllegalStateException("injected")
        peerConnection.addTransceiverError = error
        peerConnection.setRemoteDescriptionError = error
        peerConnection.localDescriptionError = error

        assertSame(error, assertThrows(IllegalStateException::class.java) { peerConnection.addTransceiver(MockAudioStreamTrack()) })
        assertSame(
            error,
            assertThrows(IllegalStateException::class.java) {
                peerConnection.addTransceiver(MockAudioStreamTrack(), RtpTransceiver.RtpTransceiverInit())
            },
        )
        assertSame(
            error,
            assertThrows(IllegalStateException::class.java) {
                peerConnection.setRemoteDescription(mock(SdpObserver::class.java), SessionDescription(SessionDescription.Type.OFFER, "offer"))
            },
        )
        assertSame(error, assertThrows(IllegalStateException::class.java) { peerConnection.localDescription })
        assertTrue(peerConnection.transceivers.isEmpty())
    }

    @Test
    fun statsRequestsAreCountedAndAnsweredWithTheConfiguredReport() {
        val peerConnection = createPeerConnection()
        val report = RTCStatsReport(5, emptyMap())
        peerConnection.statsReport = report
        val delivered = mutableListOf<RTCStatsReport>()
        val callback = RTCStatsCollectorCallback { delivered.add(it) }

        peerConnection.getStats(callback)
        peerConnection.holdStats = true
        peerConnection.getStats(callback)
        peerConnection.deliverHeldStats()

        assertEquals(2, peerConnection.statsRequestCount)
        assertEquals(listOf(report, report), delivered)
    }

    @Test
    fun refusedStatsRequestsThrowAndAreNotAnswered() {
        val peerConnection = createPeerConnection()
        val error = IllegalArgumentException("injected")
        peerConnection.statsError = error
        val delivered = mutableListOf<RTCStatsReport>()
        val callback = RTCStatsCollectorCallback { delivered.add(it) }

        assertSame(error, assertThrows(IllegalArgumentException::class.java) { peerConnection.getStats(callback) })
        assertEquals(0, peerConnection.statsRequestCount)
        assertEquals(emptyList<RTCStatsReport>(), delivered)
    }

    @Test
    fun disposeRunsItsHookFirstAndDisposesTheRemoteTracks() {
        val peerConnection = createPeerConnection()
        val remoteTrack = MockVideoStreamTrack(strictDisposal = true)
        peerConnection.remoteTracks.add(remoteTrack)
        var disposedWhenHookRan: Boolean? = null
        peerConnection.onDispose = { disposedWhenHookRan = peerConnection.isDisposed }

        peerConnection.dispose()

        assertEquals(false, disposedWhenHookRan)
        assertTrue(remoteTrack.isDisposed)
        assertTrue(peerConnection.remoteTracks.isEmpty())
    }

    @Test
    fun prewarmerHooksRunOutsideItsMonitor() {
        val prewarmer = FakeAudioRecordPrewarmer()
        val entered = CountDownLatch(1)
        val release = CountDownLatch(1)
        prewarmer.onPrewarm = {
            entered.countDown()
            release.await(5, TimeUnit.SECONDS)
        }
        var stopHookRan = false
        prewarmer.onStop = { stopHookRan = true }

        val starter = thread(name = "starter") { prewarmer.prewarm(LocalAudioTrackOptions()) }
        assertTrue(entered.await(5, TimeUnit.SECONDS))
        prewarmer.stop()
        release.countDown()
        starter.join(5_000)

        assertTrue(stopHookRan)
        assertEquals(1, prewarmer.stopCount)
        assertEquals(1, prewarmer.prewarmCount)
        assertTrue(prewarmer.isRecording)
        assertSame(starter, prewarmer.lastPrewarmThread)
        prewarmer.simulateNativeStop()
        assertFalse(prewarmer.isRecording)
        assertEquals(1, prewarmer.stopCount)
    }

    @Test
    fun awaitBoundedFailsWhenTheConditionNeverHolds() {
        awaitBounded { true }
        assertThrows(AssertionError::class.java) { awaitBounded(timeoutMs = 20) { false } }
    }
}
