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

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import java.util.concurrent.atomic.AtomicBoolean

class AudioRecorderStateDoctorTest {

    private val flags = RecorderFlags(nativeInit = AtomicBoolean(false), nativeStart = AtomicBoolean(false))
    private val doctor = AudioRecorderStateDoctor().apply { attach(flags) }

    private fun onThreadNamed(name: String, block: () -> Unit) {
        Thread(block, name).apply {
            start()
            join()
        }
    }

    @Test
    fun startErrorClearsTheStaleStartRequest() {
        flags.nativeInit.set(true)
        flags.nativeStart.set(true)

        doctor.onStartError()

        assertFalse(flags.nativeStart.get())
        assertTrue("native stays initialised", flags.nativeInit.get())
        assertTrue(doctor.mustKeepRecorder)
    }

    @Test
    fun startErrorWithoutNativeInitNeedsNoRecorderKeeping() {
        doctor.onStartError()

        assertFalse(doctor.mustKeepRecorder)
    }

    @Test
    fun initErrorOnTheNativeWorkerThreadClearsTheStaleInitRequest() {
        flags.nativeInit.set(true)

        onThreadNamed("worker_thread - 4242") { doctor.onInitError("Failed to create a new AudioRecord instance") }

        assertFalse(flags.nativeInit.get())
    }

    @Test
    fun doubleInitMessageClearsTheStaleInitRequestOnAnyThread() {
        flags.nativeInit.set(true)

        onThreadNamed("DefaultDispatcher-worker-1") {
            doctor.onInitError("InitRecording called twice without StopRecording.")
        }

        assertFalse(flags.nativeInit.get())
    }

    @Test
    fun initErrorFromAPrewarmOrTheRecordThreadLeavesNativeStateAlone() {
        flags.nativeInit.set(true)

        onThreadNamed("DefaultDispatcher-worker-1") { doctor.onInitError("Failed to create a new AudioRecord instance") }
        onThreadNamed("AudioRecordJavaThread") { doctor.onInitError("InitAudioRecord called twice without StopRecording.") }

        assertTrue(flags.nativeInit.get())
    }

    @Test
    fun transportCloseClearsAStartRequestThatOutlivedItsConnection() {
        flags.nativeStart.set(true)

        assertTrue(doctor.onTransportClosed())

        assertFalse(flags.nativeStart.get())
    }

    @Test
    fun recorderMustBeKeptUntilANativeStopHasRun() {
        flags.nativeInit.set(true)
        flags.nativeStart.set(true)
        doctor.onStartError()

        assertFalse(doctor.onTransportClosed())
        assertTrue(doctor.mustKeepRecorder)

        flags.nativeInit.set(false)
        assertTrue(doctor.onTransportClosed())
        assertFalse(doctor.mustKeepRecorder)
    }

    @Test
    fun shutdownClearsEverything() {
        flags.nativeInit.set(true)
        flags.nativeStart.set(true)
        doctor.onStartError()

        doctor.onShutdown()

        assertFalse(flags.nativeInit.get())
        assertFalse(flags.nativeStart.get())
        assertFalse(doctor.mustKeepRecorder)
    }

    @Test
    fun firstDeliveryAfterNativeInitWaitsOnce() {
        doctor.settleBeforeFirstDelivery()
        flags.nativeInit.set(true)

        val firstStart = System.nanoTime()
        doctor.settleBeforeFirstDelivery()
        val firstMs = (System.nanoTime() - firstStart) / 1_000_000

        val secondStart = System.nanoTime()
        doctor.settleBeforeFirstDelivery()
        val secondMs = (System.nanoTime() - secondStart) / 1_000_000

        assertTrue("waited $firstMs ms", firstMs >= 9)
        assertTrue("waited $secondMs ms", secondMs < 9)
    }

    @Test
    fun unattachedDoctorDoesNothing() {
        val doctor = AudioRecorderStateDoctor()

        doctor.onStartError()
        doctor.onInitError("InitRecording called twice without StopRecording.")
        doctor.settleBeforeFirstDelivery()
        doctor.onShutdown()

        assertTrue(doctor.onTransportClosed())
        assertFalse(doctor.mustKeepRecorder)
    }

    /**
     * The doctor finds libwebrtc's flags by name. A libwebrtc update that renames them would
     * silently turn the doctor off, so fail here instead.
     */
    @Test
    fun libwebrtcStillHasTheFlagsTheDoctorLooksFor() {
        val recorderClass = Class.forName(
            AudioRecorderStateDoctor.RECORDER_CLASS_NAME,
            false,
            javaClass.classLoader,
        )

        for (name in listOf(AudioRecorderStateDoctor.NATIVE_INIT_FIELD, AudioRecorderStateDoctor.NATIVE_START_FIELD)) {
            assertEquals(AtomicBoolean::class.java, recorderClass.getDeclaredField(name).type)
        }

        val moduleClass = Class.forName(
            "livekit.org.webrtc.audio.JavaAudioDeviceModule",
            false,
            javaClass.classLoader,
        )
        assertTrue(moduleClass.declaredFields.any { it.type == recorderClass })
    }
}
