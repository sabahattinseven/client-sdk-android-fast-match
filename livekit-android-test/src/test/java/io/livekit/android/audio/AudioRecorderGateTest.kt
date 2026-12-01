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
import io.livekit.android.room.track.TrackException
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

    private fun AudioRecorderGate.hold(owner: Any = Any()): AudioRecorderGate.Hold =
        acquire(owner, options).getOrThrow()

    private fun AudioRecorderGate.refusal(owner: Any = Any()): MicrophoneFailure? =
        (acquire(owner, options).exceptionOrNull() as TrackException.MicrophoneUnavailableException?)?.reason

    @Test
    fun acquireStartsTheRecorder() {
        assertTrue(gate.acquire(Any(), options).isSuccess)
        assertTrue(prewarmer.isRecording)
    }

    @Test
    fun acquireIsRefusedWithoutPermissionAndNeverTouchesTheRecorder() {
        prewarmer.permissionGranted = false

        val failure = gate.refusal()

        assertEquals(MicrophoneFailure.PERMISSION_DENIED, failure)
        assertEquals(0, prewarmer.prewarmCount)
    }

    @Test
    fun acquireIsRefusedWhenTheRecorderCannotStart() {
        prewarmer.canRecord = false

        val failure = gate.refusal()

        assertEquals(MicrophoneFailure.RECORDER_UNAVAILABLE, failure)
    }

    @Test
    fun refusedAcquireHoldsNothing() {
        prewarmer.canRecord = false
        gate.refusal()
        prewarmer.canRecord = true
        gate.prewarm(options)

        gate.requestStop()

        assertFalse(prewarmer.isRecording)
    }

    @Test
    fun stopIsDeferredWhileATrackHoldsTheRecorder() {
        val hold = gate.hold()

        gate.requestStop()
        assertTrue(prewarmer.isRecording)

        hold.release()
        assertFalse(prewarmer.isRecording)
    }

    @Test
    fun releaseWithoutPendingStopKeepsTheRecorder() {
        val hold = gate.hold()

        hold.release()

        assertTrue(prewarmer.isRecording)
    }

    @Test
    fun transportCloseDropsHoldsAndStopsTheRecorder() {
        gate.hold()

        gate.onTransportClosed()

        assertFalse(prewarmer.isRecording)
        // The old hold is gone, so a later stop is not deferred.
        gate.prewarm(options)
        gate.requestStop()
        assertFalse(prewarmer.isRecording)
    }

    @Test
    fun shutdownStopsTheRecorderAndRefusesLaterStarts() {
        gate.hold()

        gate.shutdown()

        assertFalse(prewarmer.isRecording)
        assertEquals(MicrophoneFailure.RELEASED, gate.refusal())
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
        gate.hold(track)
        prewarmer.stop()
        var recordingWhenEnabled = false

        assertNull(gate.enableGuarded(track, options) { recordingWhenEnabled = prewarmer.isRecording })

        assertTrue(recordingWhenEnabled)
    }

    @Test
    fun enablingAPublishedTrackIsRefusedWhenTheRecorderCannotStart() {
        val track = Any()
        gate.hold(track)
        prewarmer.canRecord = false
        var enabled = false

        val failure = gate.enableGuarded(track, options) { enabled = true }

        assertEquals(MicrophoneFailure.RECORDER_UNAVAILABLE, failure?.reason)
        assertFalse(enabled)
    }

    @Test
    fun stopRequestedWhileEnablingWaitsForTheEnableToFinish() {
        val track = Any()
        gate.hold(track).release()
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
    fun holdTakenForAClosedTransportIsNotCurrent() {
        val hold = gate.hold()
        assertTrue(hold.isCurrent)

        gate.onTransportClosed()

        assertFalse(hold.isCurrent)
        assertFalse(prewarmer.isRecording)
        // Giving it back afterwards neither stops nor holds anything.
        hold.release()
        gate.prewarm(options)
        gate.requestStop()
        assertFalse(prewarmer.isRecording)
    }

    @Test
    fun aHoldGivenBackIsNotCurrent() {
        val released = gate.hold()
        val abandoned = gate.hold()

        released.release()
        abandoned.abandon()

        assertFalse(released.isCurrent)
        assertFalse(abandoned.isCurrent)
    }

    @Test
    fun abandoningOneHoldKeepsAnotherHoldOfTheSameTrack() {
        val track = Any()
        val first = gate.hold(track)
        val second = gate.hold(track)

        first.abandon()
        assertTrue(prewarmer.isRecording)

        gate.requestStop()
        assertTrue(prewarmer.isRecording)

        second.release()
        assertFalse(prewarmer.isRecording)
    }

    @Test
    fun abandoningKeepsARecorderAnotherTrackHolds() {
        gate.hold()
        val abandoned = gate.hold()

        abandoned.abandon()

        assertTrue(prewarmer.isRecording)
    }

    @Test
    fun abandoningTheLastHoldStopsTheRecorder() {
        val hold = gate.hold()

        hold.abandon()

        assertFalse(prewarmer.isRecording)
        assertEquals(1, prewarmer.stopCount)
        // Given back once only.
        hold.abandon()
        hold.release()
        assertEquals(1, prewarmer.stopCount)
    }

    @Test
    fun abandonKeepsTheRecorderWhileNativeStillPointsAtItsBuffer() {
        val flags = RecorderFlags(nativeInit = AtomicBoolean(true), nativeStart = AtomicBoolean(true))
        doctor.attach(flags)
        val hold = gate.hold()
        doctor.onStartError()

        hold.abandon()

        assertTrue(prewarmer.isRecording)
    }

    @Test
    fun enablingATrackWhoseTransportClosedDoesNotOpenTheMicrophone() {
        val track = Any()
        gate.hold(track)
        gate.onTransportClosed()
        val prewarmsBefore = prewarmer.prewarmCount
        var enabled = false

        assertNull(gate.enableGuarded(track, options) { enabled = true })

        assertTrue(enabled)
        assertEquals(prewarmsBefore, prewarmer.prewarmCount)
        assertFalse(prewarmer.isRecording)
    }

    @Test
    fun aCloseDuringAStartMakesTheHoldStale() {
        prewarmer.onPrewarm = {
            prewarmer.onPrewarm = null
            // A teardown on the same thread, which the gate's reentrant lock lets in.
            gate.onTransportClosed()
        }

        val hold = gate.hold()

        assertFalse(hold.isCurrent)
        assertTrue("the start itself went through", prewarmer.isRecording)
        // Not held: abandoning it stops the recorder nothing else holds.
        hold.abandon()
        assertFalse(prewarmer.isRecording)
    }

    @Test
    fun aStopRequestedWhileEnablingAPublishedTrackWaitsForItsUnpublish() {
        val track = Any()
        val hold = gate.hold(track)

        gate.enableGuarded(track, options) { gate.requestStop() }

        assertTrue(prewarmer.isRecording)
        hold.release()
        assertFalse(prewarmer.isRecording)
    }

    @Test
    fun aHoldKeptForItsTransportOutlivesReleaseAndAbandon() {
        val hold = gate.hold()

        hold.keepForTransport()
        hold.abandon()
        hold.release()
        gate.requestStop()

        assertTrue(prewarmer.isRecording)
        assertTrue(hold.isCurrent)
        gate.onTransportClosed()
        assertFalse(hold.isCurrent)
        assertFalse(prewarmer.isRecording)
    }

    @Test
    fun aKeptHoldStillStartsTheRecorderBeforeItsTrackIsEnabled() {
        val track = Any()
        gate.hold(track).keepForTransport()
        prewarmer.stop()
        var recordingWhenEnabled = false

        assertNull(gate.enableGuarded(track, options) { recordingWhenEnabled = prewarmer.isRecording })

        assertTrue(recordingWhenEnabled)
    }

    @Test
    fun shutdownDropsAKeptHold() {
        val hold = gate.hold()
        hold.keepForTransport()

        gate.shutdown()

        assertFalse(hold.isCurrent)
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
        assertTrue(gate.acquire(Any(), options).isSuccess)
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

        assertTrue(gate.acquire(Any(), options).isSuccess)
        gate.shutdown()
        assertTrue(gate.acquire(Any(), options).isSuccess)
    }
}
