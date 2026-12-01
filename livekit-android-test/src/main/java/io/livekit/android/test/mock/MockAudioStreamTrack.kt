/*
 * Copyright 2023-2026 LiveKit, Inc.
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

import livekit.org.webrtc.AudioTrack
import livekit.org.webrtc.audio.AudioProcessingOptions
import livekit.org.webrtc.audio.AudioProcessingOptionsResult
import java.util.concurrent.atomic.AtomicInteger

/**
 * @param strictDisposal when true, the track behaves like a libwebrtc track once disposed: its
 * methods throw [IllegalStateException] with [DISPOSED_TRACK_MESSAGE], and so does a second
 * [dispose].
 */
class MockAudioStreamTrack(
    val id: String = "id",
    val kind: String = AUDIO_TRACK_KIND,
    var enabled: Boolean = true,
    var state: State = State.LIVE,
    val strictDisposal: Boolean = false,
) : AudioTrack(1L) {

    @Volatile
    var disposed = false
    var lastAudioProcessingOptions: AudioProcessingOptions? = null
    var audioProcessingOptionsResult: AudioProcessingOptionsResult = AudioProcessingOptionsResult.stored()

    /**
     * Runs at the start of every [id] call, on the calling thread, before anything else. Lets a
     * test hold a caller inside `id()`.
     */
    @Volatile
    var onId: (() -> Unit)? = null

    private val kindCallCount = AtomicInteger()

    /** How many times [kind] was called, including calls that threw. */
    val kindCalls: Int
        get() = kindCallCount.get()

    override fun setAudioProcessingOptions(options: AudioProcessingOptions): AudioProcessingOptionsResult {
        checkNotDisposed()
        lastAudioProcessingOptions = options
        return audioProcessingOptionsResult
    }

    override fun id(): String {
        onId?.invoke()
        checkNotDisposed()
        return id
    }

    override fun kind(): String {
        kindCallCount.incrementAndGet()
        checkNotDisposed()
        return kind
    }

    override fun enabled(): Boolean {
        checkNotDisposed()
        return enabled
    }

    override fun setEnabled(enable: Boolean): Boolean {
        checkNotDisposed()
        enabled = enable
        return true
    }

    override fun state(): State {
        checkNotDisposed()
        return state
    }

    override fun dispose() {
        if (strictDisposal) {
            checkNotDisposed()
        } else if (disposed) {
            throw IllegalStateException("already disposed")
        }
        disposed = true
    }

    override fun isDisposed(): Boolean = disposed

    override fun setVolume(volume: Double) {
        checkNotDisposed()
    }

    private fun checkNotDisposed() {
        check(!(strictDisposal && disposed)) { DISPOSED_TRACK_MESSAGE }
    }
}
