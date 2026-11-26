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

import androidx.annotation.VisibleForTesting
import io.livekit.android.util.LKLog
import livekit.org.webrtc.audio.JavaAudioDeviceModule
import java.util.concurrent.atomic.AtomicBoolean

/**
 * The two flags libwebrtc's Java recorder keeps about what native code asked of it.
 *
 * @suppress
 */
class RecorderFlags(
    val nativeInit: AtomicBoolean,
    val nativeStart: AtomicBoolean,
)

/**
 * Repairs the bookkeeping of libwebrtc's Java audio recorder (`WebRtcAudioRecord`) after a
 * failure, as a second line of defence behind [AudioRecorderGate].
 *
 * The recorder tracks native requests in two flags that only a native-initiated stop clears,
 * and native code skips that stop when its own start or init failed. A stale start flag makes
 * the next native start throw into JNI, which aborts the process; a stale init flag makes a
 * later recording thread deliver audio to a native recorder that was never set up, which
 * crashes in the capture resampler. Neither is fixed in any published libwebrtc build
 * (livekit/libwebrtc#343, #315).
 *
 * The flags are private to libwebrtc, so they are reached by reflection; when that fails this
 * class does nothing.
 *
 * @suppress
 */
class AudioRecorderStateDoctor {

    @Volatile
    private var flags: RecorderFlags? = null

    /**
     * Set when a start failed while native code had the recorder initialised. Native code then
     * keeps a pointer to the Java recorder's buffer until its next successful stop, so the Java
     * recorder must not be torn down (which frees that buffer) in the meantime.
     */
    private val startFailedLatch = AtomicBoolean(false)

    private val settledFirstDelivery = AtomicBoolean(false)

    fun attach(audioDeviceModule: JavaAudioDeviceModule) {
        attach(locateRecorderFlags(audioDeviceModule))
    }

    @VisibleForTesting
    fun attach(flags: RecorderFlags?) {
        this.flags = flags
        if (flags == null) {
            LKLog.w { "Audio recorder state is not reachable on this libwebrtc build; recorder repair is disabled." }
        } else {
            LKLog.i { "Audio recorder state doctor attached." }
        }
    }

    @VisibleForTesting
    val isAttached: Boolean
        get() = flags != null

    /** Whether tearing down the Java recorder is currently unsafe, see [startFailedLatch]. */
    val mustKeepRecorder: Boolean
        get() = startFailedLatch.get()

    /**
     * Called from libwebrtc's start error callback, on whichever thread the start ran.
     *
     * A failed start leaves no recording thread, so native code cannot be recording and a set
     * start flag is stale by definition.
     */
    fun onStartError() {
        val flags = flags ?: return
        if (flags.nativeStart.getAndSet(false)) {
            LKLog.w { "Cleared a stale native start request after a failed audio record start." }
        }
        if (flags.nativeInit.get()) {
            startFailedLatch.set(true)
        }
    }

    /**
     * Called from libwebrtc's init error callback, on whichever thread the init ran.
     *
     * Only an init requested by native code leaves native code uninitialised when it fails. The
     * same callback also fires for Java-only prewarms and for the recording thread's own
     * re-initialisation, where native code may be validly initialised: clearing the flag there
     * would silence the microphone.
     */
    fun onInitError(errorMessage: String?) {
        val flags = flags ?: return
        val requestedByNative = errorMessage?.startsWith(NATIVE_DOUBLE_INIT_MESSAGE) == true ||
            Thread.currentThread().name.contains(WEBRTC_WORKER_THREAD_NAME)
        if (requestedByNative && flags.nativeInit.getAndSet(false)) {
            LKLog.w { "Cleared a stale native init request after a failed audio record init." }
        }
    }

    /**
     * Called once every peer connection is disposed. No audio sender exists at that point, so
     * native code is not recording.
     *
     * @return whether the Java recorder may be stopped now.
     */
    fun onTransportClosed(): Boolean {
        val flags = flags ?: return true
        if (flags.nativeStart.getAndSet(false)) {
            LKLog.w { "Cleared a stale native start request left behind by a closed connection." }
        }
        if (startFailedLatch.get()) {
            if (flags.nativeInit.get()) {
                return false
            }
            // A native stop has run since the failure and dropped native's buffer pointer.
            startFailedLatch.set(false)
        }
        return true
    }

    /**
     * Called right before the audio device module is released. Clearing the flags makes the
     * following Java-side stop effective: with a start flag set it would be ignored.
     */
    fun onShutdown() {
        val flags = flags ?: return
        flags.nativeStart.set(false)
        flags.nativeInit.set(false)
        startFailedLatch.set(false)
    }

    /**
     * Called on the recording thread just before each buffer is handed to native code.
     *
     * The very first native init of a module stores its buffer size only after the Java init
     * call returns, while an already running (prewarmed) recording thread may deliver as soon
     * as the init flag is set. Waiting once here closes that window.
     */
    fun settleBeforeFirstDelivery() {
        val flags = flags ?: return
        if (!settledFirstDelivery.get() && flags.nativeInit.get() && settledFirstDelivery.compareAndSet(false, true)) {
            try {
                Thread.sleep(FIRST_DELIVERY_SETTLE_MS)
            } catch (e: InterruptedException) {
                Thread.currentThread().interrupt()
            }
        }
    }

    companion object {
        private const val NATIVE_DOUBLE_INIT_MESSAGE = "InitRecording called twice"
        private const val WEBRTC_WORKER_THREAD_NAME = "worker_thread"
        private const val FIRST_DELIVERY_SETTLE_MS = 10L

        @VisibleForTesting
        const val RECORDER_CLASS_NAME = "livekit.org.webrtc.audio.WebRtcAudioRecord"

        @VisibleForTesting
        const val NATIVE_INIT_FIELD = "nativeCalledInitRecording"

        @VisibleForTesting
        const val NATIVE_START_FIELD = "nativeCalledStartRecording"

        /**
         * The recorder is a package-private class behind a public field of the module, and its
         * flag names are kept from obfuscation by this library's consumer rules.
         */
        @Suppress("TooGenericExceptionCaught")
        private fun locateRecorderFlags(audioDeviceModule: JavaAudioDeviceModule): RecorderFlags? {
            return try {
                val recorderField = JavaAudioDeviceModule::class.java.declaredFields
                    .firstOrNull { it.type.name == RECORDER_CLASS_NAME } ?: return null
                recorderField.isAccessible = true
                val recorder = recorderField.get(audioDeviceModule) ?: return null

                fun flag(name: String): AtomicBoolean? {
                    val field = recorder.javaClass.getDeclaredField(name)
                    field.isAccessible = true
                    return field.get(recorder) as? AtomicBoolean
                }
                RecorderFlags(
                    nativeInit = flag(NATIVE_INIT_FIELD) ?: return null,
                    nativeStart = flag(NATIVE_START_FIELD) ?: return null,
                )
            } catch (e: Throwable) {
                LKLog.w(e) { "Could not locate the audio recorder state." }
                null
            }
        }
    }
}
