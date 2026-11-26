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
import io.livekit.android.util.LKLog
import java.util.Collections
import java.util.IdentityHashMap
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock

/**
 * Makes sure libwebrtc never has to create or start the platform `AudioRecord` on its own.
 *
 * When native code starts recording and the recorder is not already running, it creates and
 * starts one itself, and a failure there (microphone held by another app, app in the
 * background, missing permission) corrupts state that crashes the process on a later start;
 * see [AudioRecorderStateDoctor]. A recorder that is already running at the Java level cannot
 * fail that way. So every transition that makes native code start recording (publishing an
 * audio track, unmuting it) first goes through here to start the recorder from Java, and is
 * refused when that is not possible.
 *
 * @suppress
 */
class AudioRecorderGate internal constructor(
    private val prewarmer: AudioRecordPrewarmer,
    private val doctor: AudioRecorderStateDoctor,
    private val latencyPrewarmEnabled: Boolean,
    private val hasRecordPermission: () -> Boolean,
) {
    // Guards the fields below and every call into the prewarmer. Never held across a hop to
    // the RTC thread, so it is safe to take from any thread.
    private val lock = ReentrantLock()

    // Tracks that are published, or being published, on a live transport. Native code may start
    // recording for any of them at any moment, so the recorder is kept running while one exists.
    private val holders: MutableSet<Any> = Collections.newSetFromMap(IdentityHashMap())
    private var stopPending = false
    private var isShutDown = false

    private val enforced: Boolean
        get() = prewarmer !is NoAudioRecordPrewarmer

    /**
     * Starts the recorder ahead of time, purely to save start-up latency later.
     *
     * @return null when the recorder is running (or prewarming is turned off), otherwise why it
     * could not be started.
     */
    fun prewarm(options: LocalAudioTrackOptions): TrackException.MicrophoneUnavailableException? {
        if (!latencyPrewarmEnabled) {
            return null
        }
        return lock.withLock { ensureRecordingLocked(options) }
    }

    /**
     * Starts the recorder for [owner], which is about to be published, and keeps it running
     * until [release] or [onTransportClosed].
     *
     * @return null on success, otherwise why the microphone is unavailable. Nothing is held then.
     */
    fun acquire(owner: Any, options: LocalAudioTrackOptions): TrackException.MicrophoneUnavailableException? {
        return lock.withLock {
            val failure = ensureRecordingLocked(options)
            if (failure == null) {
                holders.add(owner)
            }
            failure
        }
    }

    fun release(owner: Any) {
        lock.withLock {
            if (holders.remove(owner) && holders.isEmpty() && stopPending) {
                stopLocked()
            }
        }
    }

    /**
     * Runs [enable], which lets native code start recording for [owner] before it returns.
     *
     * For a published track the recorder is started first, and a concurrent [requestStop] is
     * held back until [enable] has returned.
     *
     * @return null when [enable] ran, otherwise why it was refused.
     */
    fun enableGuarded(
        owner: Any,
        options: LocalAudioTrackOptions,
        enable: () -> Unit,
    ): TrackException.MicrophoneUnavailableException? {
        // A hold of its own rather than the lock: enable() blocks on the RTC thread, and the
        // lock must never be held across that.
        val guard = Any()
        lock.withLock {
            if (holders.contains(owner)) {
                ensureRecordingLocked(options)?.let { return it }
            }
            holders.add(guard)
        }
        try {
            enable()
        } finally {
            release(guard)
        }
        return null
    }

    /**
     * Stops the recorder if native code is not using it. While a published track still relies
     * on it the stop is deferred until that track is released.
     */
    fun requestStop() {
        lock.withLock {
            if (holders.isEmpty()) {
                stopLocked()
            } else {
                stopPending = true
            }
        }
    }

    /**
     * Called once every peer connection is disposed: no track can make native code record
     * anymore, so a recorder that is still running is only a leftover prewarm.
     */
    fun onTransportClosed() {
        lock.withLock {
            holders.clear()
            if (doctor.onTransportClosed()) {
                stopLocked()
            }
        }
    }

    /**
     * Stops the recorder for good, before the audio device module is released.
     */
    fun shutdown() {
        lock.withLock {
            isShutDown = true
            holders.clear()
            doctor.onShutdown()
            stopLocked()
        }
    }

    private fun stopLocked() {
        stopPending = false
        if (doctor.mustKeepRecorder) {
            return
        }
        prewarmer.stop()
    }

    private fun ensureRecordingLocked(options: LocalAudioTrackOptions): TrackException.MicrophoneUnavailableException? {
        if (!enforced) {
            prewarmer.prewarm(options)
            return null
        }
        val failure = when {
            isShutDown -> MicrophoneFailure.RELEASED
            !hasRecordPermission() -> MicrophoneFailure.PERMISSION_DENIED
            !prewarmer.prewarm(options) -> MicrophoneFailure.RECORDER_UNAVAILABLE
            else -> return null
        }
        LKLog.w { "Microphone is unavailable: $failure" }
        return TrackException.MicrophoneUnavailableException(failure)
    }
}
