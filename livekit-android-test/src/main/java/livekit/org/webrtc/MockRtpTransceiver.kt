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

package livekit.org.webrtc

import io.livekit.android.test.mock.MockAudioStreamTrack
import io.livekit.android.test.mock.MockMediaStreamTrack
import io.livekit.android.test.mock.MockRtpReceiver
import io.livekit.android.test.mock.MockRtpSender
import io.livekit.android.test.mock.MockVideoStreamTrack
import livekit.org.webrtc.RtpTransceiver.RtpTransceiverDirection
import org.mockito.Mockito
import java.util.UUID

object MockRtpTransceiver {
    /**
     * Like libwebrtc, the transceiver does not go through [track] after its creation: its media
     * type comes from the kind a mock track was created with, and its sender reports a live copy
     * of a mock track, which stays usable after the caller disposes [track].
     */
    fun create(
        track: MediaStreamTrack,
        init: RtpTransceiver.RtpTransceiverInit = RtpTransceiver.RtpTransceiverInit(),
    ): RtpTransceiver {
        val mock = Mockito.mock(RtpTransceiver::class.java)
        val id = UUID.randomUUID().toString()
        val createdKind = track.mockKind()
        Mockito.`when`(mock.mediaType).then {
            val kind = createdKind ?: track.kind()
            return@then when (kind) {
                MediaStreamTrack.AUDIO_TRACK_KIND -> MediaStreamTrack.MediaType.MEDIA_TYPE_AUDIO
                MediaStreamTrack.VIDEO_TRACK_KIND -> MediaStreamTrack.MediaType.MEDIA_TYPE_VIDEO
                else -> throw IllegalStateException("illegal kind: $kind")
            }
        }

        val direction = RtpTransceiverDirection.fromNativeIndex(init.directionNativeIndex)

        when (direction) {
            RtpTransceiverDirection.SEND_RECV, RtpTransceiverDirection.SEND_ONLY -> {
                val sender = MockRtpSender.create(id = id, track = track.senderCopy())
                Mockito.`when`(mock.sender)
                    .then { sender }
            }

            else -> {}
        }

        when (direction) {
            RtpTransceiverDirection.SEND_RECV, RtpTransceiverDirection.RECV_ONLY -> {
                val receiver = MockRtpReceiver.create(id = id)
                Mockito.`when`(mock.receiver)
                    .then { receiver }
            }

            else -> {}
        }

        return mock
    }

    /** The kind a mock track was created with, read without calling (and counting) `kind()`. */
    private fun MediaStreamTrack.mockKind(): String? = when (this) {
        is MockAudioStreamTrack -> this.kind
        is MockVideoStreamTrack -> this.kind
        is MockMediaStreamTrack -> this.kind
        else -> null
    }

    /** The sender's own wrapper of a mock track: same id and kind, never disposed by the caller. */
    private fun MediaStreamTrack.senderCopy(): MediaStreamTrack? = when (this) {
        is MockAudioStreamTrack -> MockAudioStreamTrack(id = this.id, kind = this.kind)
        is MockVideoStreamTrack -> MockVideoStreamTrack(id = this.id, kind = this.kind)
        is MockMediaStreamTrack -> MockMediaStreamTrack(id = this.id, kind = this.kind)
        else -> null
    }
}
