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

import livekit.org.webrtc.VideoSink
import livekit.org.webrtc.VideoTrack
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger

/**
 * @param strictDisposal when true, the track behaves like a libwebrtc track once disposed: its
 * methods throw [IllegalStateException] with [DISPOSED_TRACK_MESSAGE], [isDisposed] reports it,
 * a second [dispose] throws, and [removeSink] finds nothing to remove. When false, [dispose] only
 * sets [disposed].
 */
class MockVideoStreamTrack(
    val id: String = UUID.randomUUID().toString(),
    val kind: String = VIDEO_TRACK_KIND,
    var enabled: Boolean = true,
    var state: State = State.LIVE,
    val strictDisposal: Boolean = false,
) : VideoTrack(1L) {
    val sinks = mutableSetOf<VideoSink>()

    private var shouldReceive = true

    /** Whether [dispose] has been called. */
    @Volatile
    var disposed = false
        private set

    private val kindCallCount = AtomicInteger()
    private val setShouldReceiveCallCount = AtomicInteger()

    /** How many times [kind] was called, including calls that threw. */
    val kindCalls: Int
        get() = kindCallCount.get()

    /** How many times [setShouldReceive] was called, including calls that threw. */
    val setShouldReceiveCalls: Int
        get() = setShouldReceiveCallCount.get()

    override fun id(): String {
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

    override fun shouldReceive(): Boolean {
        checkNotDisposed()
        return shouldReceive
    }

    override fun setShouldReceive(shouldReceive: Boolean) {
        setShouldReceiveCallCount.incrementAndGet()
        checkNotDisposed()
        this.shouldReceive = shouldReceive
    }

    override fun state(): State {
        checkNotDisposed()
        return state
    }

    override fun dispose() {
        if (strictDisposal) {
            checkNotDisposed()
            sinks.clear()
        }
        disposed = true
    }

    override fun isDisposed(): Boolean = strictDisposal && disposed

    override fun addSink(sink: VideoSink) {
        checkNotDisposed()
        sinks.add(sink)
    }

    override fun removeSink(sink: VideoSink) {
        sinks.remove(sink)
    }

    private fun checkNotDisposed() {
        check(!(strictDisposal && disposed)) { DISPOSED_TRACK_MESSAGE }
    }
}
