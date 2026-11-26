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

package io.livekit.android.audio

import io.livekit.android.room.track.LocalAudioTrackOptions
import io.livekit.android.room.track.MicrophoneFailure
import io.livekit.android.test.mock.audio.FakeAudioRecordPrewarmer
import io.livekit.android.test.mock.audio.createTestAudioRecorderGate
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test
import java.util.concurrent.atomic.AtomicBoolean

class AudioRecorderGateTest {

    private val prewarmer = FakeAudioRecordPrewarmer()
    private val doctor = AudioRecorderStateDoctor()
    private val gate = createTestAudioRecorderGate(prewarmer, doctor)
    private val options = LocalAudioTrackOptions()

    @Test
    fun acquireStartsTheRecorder() {
        assertNull(gate.acquire(Any(), options))
        assertTrue(prewarmer.isRecording)
    }

    @Test
    fun acquireIsRefusedWithoutPermissionAndNeverTouchesTheRecorder() {
        prewarmer.permissionGranted = false

        val failure = gate.acquire(Any(), options)

        assertEquals(MicrophoneFailure.PERMISSION_DENIED, failure?.reason)
        assertEquals(0, prewarmer.prewarmCount)
    }

    @Test
    fun acquireIsRefusedWhenTheRecorderCannotStart() {
        prewarmer.canRecord = false

        val failure = gate.acquire(Any(), options)

        assertEquals(MicrophoneFailure.RECORDER_UNAVAILABLE, failure?.reason)
    }

    @Test
    fun refusedAcquireHoldsNothing() {
        prewarmer.canRecord = false
        gate.acquire(Any(), options)
        prewarmer.canRecord = true
        gate.prewarm(options)

        gate.requestStop()

        assertFalse(prewarmer.isRecording)
    }

    @Test
    fun stopIsDeferredWhileATrackHoldsTheRecorder() {
        val track = Any()
        gate.acquire(track, options)

        gate.requestStop()
        assertTrue(prewarmer.isRecording)

        gate.release(track)
        assertFalse(prewarmer.isRecording)
    }

    @Test
    fun releaseWithoutPendingStopKeepsTheRecorder() {
        val track = Any()
        gate.acquire(track, options)

        gate.release(track)

        assertTrue(prewarmer.isRecording)
    }

    @Test
    fun transportCloseDropsHoldsAndStopsTheRecorder() {
        gate.acquire(Any(), options)

        gate.onTransportClosed()

        assertFalse(prewarmer.isRecording)
        // The old hold is gone, so a later stop is not deferred.
        gate.prewarm(options)
        gate.requestStop()
        assertFalse(prewarmer.isRecording)
    }

    @Test
    fun shutdownStopsTheRecorderAndRefusesLaterStarts() {
        gate.acquire(Any(), options)

        gate.shutdown()

        assertFalse(prewarmer.isRecording)
        assertEquals(MicrophoneFailure.RELEASED, gate.acquire(Any(), options)?.reason)
        assertEquals(MicrophoneFailure.RELEASED, gate.prewarm(options)?.reason)
        assertFalse(prewarmer.isRecording)
    }

    @Test
    fun enablingAnUnpublishedTrackDoesNotOpenTheMicrophone() {
        var enabled = false

        assertNull(gate.enableGuarded(Any(), options) { enabled = true })

        assertTrue(enabled)
        assertEquals(0, prewarmer.prewarmCount)
    }

    @Test
    fun enablingAPublishedTrackStartsTheRecorderFirst() {
        val track = Any()
        gate.acquire(track, options)
        prewarmer.stop()
        var recordingWhenEnabled = false

        assertNull(gate.enableGuarded(track, options) { recordingWhenEnabled = prewarmer.isRecording })

        assertTrue(recordingWhenEnabled)
    }

    @Test
    fun enablingAPublishedTrackIsRefusedWhenTheRecorderCannotStart() {
        val track = Any()
        gate.acquire(track, options)
        prewarmer.canRecord = false
        var enabled = false

        val failure = gate.enableGuarded(track, options) { enabled = true }

        assertEquals(MicrophoneFailure.RECORDER_UNAVAILABLE, failure?.reason)
        assertFalse(enabled)
    }

    @Test
    fun stopRequestedWhileEnablingWaitsForTheEnableToFinish() {
        val track = Any()
        gate.acquire(track, options)
        gate.release(track)
        var recordingAfterStopRequest = false

        gate.enableGuarded(track, options) {
            gate.requestStop()
            recordingAfterStopRequest = prewarmer.isRecording
        }

        assertTrue(recordingAfterStopRequest)
        assertFalse(prewarmer.isRecording)
    }

    @Test
    fun recorderIsKeptWhileNativeStillPointsAtItsBuffer() {
        val flags = RecorderFlags(nativeInit = AtomicBoolean(true), nativeStart = AtomicBoolean(true))
        doctor.attach(flags)
        gate.prewarm(options)
        doctor.onStartError()

        gate.onTransportClosed()
        assertTrue(prewarmer.isRecording)

        // A native stop clears the init flag; the next close may tear the recorder down.
        flags.nativeInit.set(false)
        gate.onTransportClosed()
        assertFalse(prewarmer.isRecording)
    }

    @Test
    fun prewarmIsSkippedWhenLatencyPrewarmingIsOff() {
        val gate = AudioRecorderGate(
            prewarmer = prewarmer,
            doctor = doctor,
            latencyPrewarmEnabled = false,
            hasRecordPermission = { true },
        )

        assertNull(gate.prewarm(options))
        assertEquals(0, prewarmer.prewarmCount)

        // Publishing still starts the recorder: that is what keeps native code from doing it.
        assertNull(gate.acquire(Any(), options))
        assertTrue(prewarmer.isRecording)
    }

    @Test
    fun unmanagedRecorderIsNeverRefused() {
        val gate = AudioRecorderGate(
            prewarmer = NoAudioRecordPrewarmer(),
            doctor = doctor,
            latencyPrewarmEnabled = true,
            hasRecordPermission = { false },
        )

        assertNull(gate.acquire(Any(), options))
        gate.shutdown()
        assertNull(gate.acquire(Any(), options))
    }
}
