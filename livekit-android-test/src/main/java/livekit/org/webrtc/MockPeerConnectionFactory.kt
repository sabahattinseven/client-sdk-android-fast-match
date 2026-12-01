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

import io.livekit.android.test.mock.MockAudioSource
import io.livekit.android.test.mock.MockAudioStreamTrack
import io.livekit.android.test.mock.MockPeerConnection
import io.livekit.android.test.mock.MockVideoSource
import io.livekit.android.test.mock.MockVideoStreamTrack
import java.util.Collections

class MockPeerConnectionFactory : PeerConnectionFactory(1L) {
    /**
     * Every peer connection this factory has created, oldest first.
     */
    val peerConnections: MutableList<MockPeerConnection> = Collections.synchronizedList(mutableListOf())

    /**
     * When set, creation fails (returns null, as the native factory does) once this many
     * peer connections have been created.
     */
    var peerConnectionLimit: Int? = null

    /**
     * Runs for every peer connection this factory creates, on the creating thread, before the
     * connection is handed out. Reaches the connections a reconnect or a room switch creates.
     */
    @Volatile
    var onPeerConnectionCreated: ((MockPeerConnection) -> Unit)? = null

    override fun createPeerConnectionInternal(
        rtcConfig: PeerConnection.RTCConfiguration,
        constraints: MediaConstraints?,
        observer: PeerConnection.Observer?,
        sslCertificateVerifier: SSLCertificateVerifier?,
    ): PeerConnection? {
        val limit = peerConnectionLimit
        if (limit != null && peerConnections.size >= limit) {
            return null
        }
        val peerConnection = MockPeerConnection(rtcConfig, observer)
        peerConnections.add(peerConnection)
        onPeerConnectionCreated?.invoke(peerConnection)
        return peerConnection
    }

    override fun createAudioSource(constraints: MediaConstraints?): AudioSource {
        return MockAudioSource()
    }

    override fun createAudioTrack(id: String, source: AudioSource?): AudioTrack {
        return MockAudioStreamTrack(id = id)
    }

    override fun createVideoSource(isScreencast: Boolean, alignTimestamps: Boolean): VideoSource {
        return MockVideoSource()
    }

    override fun createVideoSource(isScreencast: Boolean): VideoSource {
        return MockVideoSource()
    }

    override fun createVideoTrack(id: String, source: VideoSource?): VideoTrack {
        return MockVideoStreamTrack(id = id)
    }

    override fun getRtpSenderCapabilities(mediaType: MediaStreamTrack.MediaType): RtpCapabilities {
        return RtpCapabilities(
            listOf(
                RtpCapabilities.CodecCapability().apply {
                    name = "VP8"
                    mimeType = "video/VP8"
                    kind = MediaStreamTrack.MediaType.MEDIA_TYPE_VIDEO
                    parameters = emptyMap()
                },
                RtpCapabilities.CodecCapability().apply {
                    name = "H264"
                    mimeType = "video/H264"
                    kind = MediaStreamTrack.MediaType.MEDIA_TYPE_VIDEO
                    parameters = mapOf("profile-level-id" to "640c1f")
                },
                RtpCapabilities.CodecCapability().apply {
                    name = "H264"
                    mimeType = "video/H264"
                    kind = MediaStreamTrack.MediaType.MEDIA_TYPE_VIDEO
                    parameters = mapOf("profile-level-id" to "42e01f")
                },
                RtpCapabilities.CodecCapability().apply {
                    name = "AV1"
                    mimeType = "video/AV1"
                    kind = MediaStreamTrack.MediaType.MEDIA_TYPE_VIDEO
                    parameters = emptyMap()
                },
                RtpCapabilities.CodecCapability().apply {
                    name = "VP9"
                    mimeType = "video/VP9"
                    kind = MediaStreamTrack.MediaType.MEDIA_TYPE_VIDEO
                    parameters = mapOf("profile-id" to "0")
                },
            ),
            emptyList(),
        )
    }

    var disposed = true
    override fun dispose() {
        disposed = false
    }
}
