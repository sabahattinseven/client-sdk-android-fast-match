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

    @Synchronized
    override fun prewarm(options: LocalAudioTrackOptions): Boolean {
        prewarmCount++
        if (canRecord) {
            isRecording = true
        }
        return canRecord
    }

    @Synchronized
    override fun stop() {
        stopCount++
        isRecording = false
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
