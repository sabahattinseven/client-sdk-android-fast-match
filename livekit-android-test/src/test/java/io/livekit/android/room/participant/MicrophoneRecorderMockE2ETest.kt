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

package io.livekit.android.room.participant

import io.livekit.android.events.RoomEvent
import io.livekit.android.room.track.LocalAudioTrack
import io.livekit.android.room.track.LocalAudioTrackOptions
import io.livekit.android.room.track.MicrophoneFailure
import io.livekit.android.room.track.Track
import io.livekit.android.room.track.TrackException
import io.livekit.android.test.MockE2ETest
import io.livekit.android.test.events.EventCollector
import io.livekit.android.test.mock.audio.FakeAudioRecordPrewarmer
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.test.advanceUntilIdle
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner

/**
 * libwebrtc must never be left to open the microphone on its own: every path that makes it
 * start recording is refused when the recorder cannot be started from Java first.
 */
@ExperimentalCoroutinesApi
@RunWith(RobolectricTestRunner::class)
class MicrophoneRecorderMockE2ETest : MockE2ETest() {

    private lateinit var recorder: FakeAudioRecordPrewarmer

    @Before
    fun setupRecorder() {
        recorder = component.audioRecordPrewarmer()
    }

    private fun micPublication() = room.localParticipant.getTrackPublication(Track.Source.MICROPHONE)

    @Test
    fun enablingTheMicStartsTheRecorderBeforePublishing() = runTest {
        connect()

        assertTrue(room.localParticipant.setMicrophoneEnabled(true))

        assertNotNull(micPublication())
        assertTrue(recorder.isRecording)
    }

    @Test
    fun enablingTheMicIsRefusedWhenTheMicrophoneIsBusy() = runTest {
        connect()
        recorder.canRecord = false
        val requestsBefore = wsFactory.ws.sentRequests.size
        val collector = EventCollector(room.events, coroutineRule.scope)

        assertFalse(room.localParticipant.setMicrophoneEnabled(true))
        advanceUntilIdle()

        assertNull(micPublication())
        assertEquals("nothing was sent to the server", requestsBefore, wsFactory.ws.sentRequests.size)
        val failure = collector.stopCollecting()
            .filterIsInstance<RoomEvent.TrackPublicationFailed>()
            .single()
        assertEquals(
            MicrophoneFailure.RECORDER_UNAVAILABLE,
            (failure.e as TrackException.MicrophoneUnavailableException).reason,
        )
    }

    @Test
    fun enablingTheMicIsRefusedWithoutPermissionAndNeverTouchesTheRecorder() = runTest {
        connect()
        recorder.permissionGranted = false

        assertFalse(room.localParticipant.setMicrophoneEnabled(true))

        assertNull(micPublication())
        assertEquals(0, recorder.prewarmCount)
    }

    @Test
    fun micCanBeEnabledOnceTheMicrophoneIsFreeAgain() = runTest {
        connect()
        recorder.canRecord = false
        assertFalse(room.localParticipant.setMicrophoneEnabled(true))

        recorder.canRecord = true

        assertTrue(room.localParticipant.setMicrophoneEnabled(true))
        assertNotNull(micPublication())
    }

    @Test
    fun unmutingIsRefusedWhenTheMicrophoneIsBusy() = runTest {
        connect()
        room.localParticipant.setMicrophoneEnabled(true)
        room.localParticipant.setMicrophoneEnabled(false)
        recorder.canRecord = false

        assertFalse(room.localParticipant.setMicrophoneEnabled(true))

        assertTrue(micPublication()!!.muted)
        assertFalse(micPublication()!!.track!!.enabled)
    }

    @Test
    fun unmutingStartsTheRecorderAgain() = runTest {
        connect()
        room.localParticipant.setMicrophoneEnabled(true)
        room.localParticipant.setMicrophoneEnabled(false)
        // What libwebrtc does on mute.
        recorder.stop()

        assertTrue(room.localParticipant.setMicrophoneEnabled(true))

        assertFalse(micPublication()!!.muted)
        assertTrue(recorder.isRecording)
    }

    @Test
    fun stoppingThePrewarmDoesNotStopAPublishedMicrophone() = runTest {
        connect()
        room.localParticipant.setMicrophoneEnabled(true)

        (micPublication()!!.track as LocalAudioTrack).stopPrewarm()

        assertTrue(recorder.isRecording)
    }

    @Test
    fun retainedDisconnectLeavesNoRecorderRunning() = runTest {
        connect()
        room.keepLocalMediaOnDisconnect = true
        room.localParticipant.setMicrophoneEnabled(true)

        room.disconnect()

        assertFalse(recorder.isRecording)
    }

    @Test
    fun releaseStopsARecorderThatWasOnlyPrewarmed() = runTest {
        val track = room.localParticipant.createAudioTrack(options = LocalAudioTrackOptions())
        assertTrue(track.prewarm())
        assertTrue(recorder.isRecording)

        room.release()

        assertFalse(recorder.isRecording)
        assertFalse("the recorder stays down after release", track.prewarm())
    }
}
