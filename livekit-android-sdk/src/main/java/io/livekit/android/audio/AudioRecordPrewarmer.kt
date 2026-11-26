/*
 * Copyright 2025-2026 LiveKit, Inc.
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
import io.livekit.android.util.LKLog
import livekit.org.webrtc.audio.AudioProcessingOptions
import livekit.org.webrtc.audio.JavaAudioDeviceModule

/**
 * @suppress
 */
interface AudioRecordPrewarmer {
    /**
     * @return whether the recorder is running afterwards.
     */
    fun prewarm(options: LocalAudioTrackOptions): Boolean
    fun stop()
}

/**
 * @suppress
 */
class NoAudioRecordPrewarmer : AudioRecordPrewarmer {
    override fun prewarm(options: LocalAudioTrackOptions): Boolean {
        return true
    }

    override fun stop() {
        // nothing to do.
    }
}

/**
 * @suppress
 */
class JavaAudioRecordPrewarmer(private val audioDeviceModule: JavaAudioDeviceModule) : AudioRecordPrewarmer {
    // libwebrtc asserts on unexpected recorder states, so both calls catch Throwable.
    @Suppress("TooGenericExceptionCaught")
    override fun prewarm(options: LocalAudioTrackOptions): Boolean {
        return try {
            audioDeviceModule.prewarmRecording(
                AudioProcessingOptions(
                    options.echoCancellation,
                    options.noiseSuppression,
                    options.autoGainControl,
                    options.highPassFilter,
                ),
            )
        } catch (e: Throwable) {
            LKLog.e(e) { "Audio record prewarm failed." }
            false
        }
    }

    @Suppress("TooGenericExceptionCaught")
    override fun stop() {
        try {
            audioDeviceModule.requestStopRecording()
        } catch (e: Throwable) {
            LKLog.e(e) { "Audio record stop failed." }
        }
    }
}
