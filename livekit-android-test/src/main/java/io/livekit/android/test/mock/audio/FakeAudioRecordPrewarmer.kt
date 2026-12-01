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

package io.livekit.android.test.mock.audio

import io.livekit.android.audio.AudioRecordPrewarmer
import io.livekit.android.audio.AudioRecorderGate
import io.livekit.android.audio.AudioRecorderStateDoctor
import io.livekit.android.room.track.LocalAudioTrackOptions

/**
 * A scriptable stand-in for the platform recorder: whether the microphone can be opened, and a
 * record of how often it was started and stopped.
 */
class FakeAudioRecordPrewarmer : AudioRecordPrewarmer {
    /** What the next [prewarm] calls report. False models a microphone that cannot be opened. */
    @Volatile
    var canRecord = true

    /** Whether the app holds the RECORD_AUDIO permission. */
    @Volatile
    var permissionGranted = true

    @Volatile
    var isRecording = false
        private set

    @Volatile
    var prewarmCount = 0
        private set

    @Volatile
    var stopCount = 0
        private set

    /**
     * Runs at the start of every [prewarm] call, on the calling thread and outside this fake's
     * monitor, so it can block a start in flight (inside the gate's lock) without blocking [stop].
     */
    @Volatile
    var onPrewarm: (() -> Unit)? = null

    /**
     * Runs at the start of every [stop] call, on the calling thread and outside this fake's monitor.
     */
    @Volatile
    var onStop: (() -> Unit)? = null

    /** The thread that made the latest [prewarm] call. */
    @Volatile
    var lastPrewarmThread: Thread? = null
        private set

    override fun prewarm(options: LocalAudioTrackOptions): Boolean {
        lastPrewarmThread = Thread.currentThread()
        onPrewarm?.invoke()
        return synchronized(this) {
            prewarmCount++
            if (canRecord) {
                isRecording = true
            }
            canRecord
        }
    }

    override fun stop() {
        onStop?.invoke()
        synchronized(this) {
            stopCount++
            isRecording = false
        }
    }

    /**
     * What libwebrtc does to the recorder by itself, for example when the last send stream goes
     * away: the recorder stops, but no [stop] call was made, so [stopCount] does not change.
     */
    fun simulateNativeStop() {
        synchronized(this) {
            isRecording = false
        }
    }
}

/**
 * A gate over [prewarmer] with the real gating logic.
 */
fun createTestAudioRecorderGate(
    prewarmer: FakeAudioRecordPrewarmer = FakeAudioRecordPrewarmer(),
    doctor: AudioRecorderStateDoctor = AudioRecorderStateDoctor(),
): AudioRecorderGate {
    return AudioRecorderGate(
        prewarmer = prewarmer,
        doctor = doctor,
        latencyPrewarmEnabled = true,
        hasRecordPermission = { prewarmer.permissionGranted },
    )
}
