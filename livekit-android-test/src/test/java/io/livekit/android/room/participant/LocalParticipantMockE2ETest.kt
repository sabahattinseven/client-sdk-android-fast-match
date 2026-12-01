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

package io.livekit.android.room.participant

import android.Manifest
import android.app.Application
import android.content.Context
import androidx.test.core.app.ApplicationProvider
import com.google.protobuf.ByteString
import io.livekit.android.ConnectOptions
import io.livekit.android.events.ParticipantEvent
import io.livekit.android.events.RoomEvent
import io.livekit.android.room.ConnectionState
import io.livekit.android.room.DefaultsManager
import io.livekit.android.room.RTCEngine
import io.livekit.android.room.ReconnectType
import io.livekit.android.room.Room
import io.livekit.android.room.RoomException
import io.livekit.android.room.track.LocalVideoTrack
import io.livekit.android.room.track.LocalVideoTrackOptions
import io.livekit.android.room.track.ScreenSharePresets
import io.livekit.android.room.track.Track
import io.livekit.android.room.track.TrackException
import io.livekit.android.room.track.TrackPublication
import io.livekit.android.room.track.VideoCaptureParameter
import io.livekit.android.room.track.VideoCodec
import io.livekit.android.room.track.VideoPreset169
import io.livekit.android.test.MockE2ETest
import io.livekit.android.test.assert.assertIsClassList
import io.livekit.android.test.coroutines.toListUntilSignal
import io.livekit.android.test.events.EventCollector
import io.livekit.android.test.mock.MockAudioStreamTrack
import io.livekit.android.test.mock.MockDataChannel
import io.livekit.android.test.mock.MockEglBase
import io.livekit.android.test.mock.MockRTCThreadToken
import io.livekit.android.test.mock.MockVideoCapturer
import io.livekit.android.test.mock.MockVideoStreamTrack
import io.livekit.android.test.mock.TestData
import io.livekit.android.test.mock.camera.MockCameraProvider
import io.livekit.android.test.mock.camera.MockCameraVideoCapturer
import io.livekit.android.test.mock.room.track.createMockLocalAudioTrack
import io.livekit.android.test.util.queuedRequestsForTest
import io.livekit.android.test.util.toPBByteString
import io.livekit.android.util.flow
import io.livekit.android.util.toOkioByteString
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.flow.takeWhile
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.StandardTestDispatcher
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runCurrent
import livekit.LivekitModels
import livekit.LivekitModels.DataPacket
import livekit.LivekitRtc
import livekit.LivekitRtc.SubscribedCodec
import livekit.LivekitRtc.SubscribedQuality
import livekit.org.webrtc.PeerConnection
import livekit.org.webrtc.RtpParameters
import livekit.org.webrtc.VideoCapturer
import livekit.org.webrtc.VideoSource
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertSame
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith
import org.mockito.Mockito
import org.mockito.Mockito.mock
import org.mockito.kotlin.argThat
import org.mockito.kotlin.whenever
import org.robolectric.RobolectricTestRunner
import org.robolectric.Shadows
import java.util.Collections
import java.util.concurrent.atomic.AtomicReference
import kotlin.time.Duration.Companion.seconds

@ExperimentalCoroutinesApi
@RunWith(RobolectricTestRunner::class)
class LocalParticipantMockE2ETest : MockE2ETest() {

    @Test
    fun disconnectCleansLocalParticipant() = runTest {
        connect()

        room.localParticipant.publishAudioTrack(
            track = createMockLocalAudioTrack(),
        )

        room.disconnect()

        assertEquals("", room.localParticipant.sid.value)
        assertNull(room.localParticipant.name)
        assertNull(room.localParticipant.identity)
        assertNull(room.localParticipant.metadata)
        assertNull(room.localParticipant.permissions)
        assertNull(room.localParticipant.participantInfo)
        assertFalse(room.localParticipant.isSpeaking)
        assertEquals(ConnectionQuality.UNKNOWN, room.localParticipant.connectionQuality)

        assertEquals(0, room.localParticipant.trackPublications.values.size)
        assertEquals(0, room.localParticipant.audioTrackPublications.size)
        assertEquals(0, room.localParticipant.videoTrackPublications.size)
    }

    @Test
    fun updateName() = runTest {
        connect()
        val newName = "new_name"
        wsFactory.ws.clearRequests()

        room.localParticipant.updateName(newName)

        val requestString = wsFactory.ws.sentRequests.first().toPBByteString()
        val sentRequest = LivekitRtc.SignalRequest.newBuilder()
            .mergeFrom(requestString)
            .build()

        assertTrue(sentRequest.hasUpdateMetadata())
        assertEquals(newName, sentRequest.updateMetadata.name)
    }

    @Test
    fun setTrackEnabledIsSynchronizedSingleSource() = runTest {
        connect()

        val context = ApplicationProvider.getApplicationContext<Context>()
        val shadowApplication = Shadows.shadowOf(context as Application)
        shadowApplication.grantPermissions(Manifest.permission.RECORD_AUDIO)
        wsFactory.unregisterSignalRequestHandler(wsFactory.defaultSignalRequestHandler)
        wsFactory.ws.clearRequests()

        val standardTestDispatcher = StandardTestDispatcher()
        val backgroundScope = CoroutineScope(coroutineContext + Job() + standardTestDispatcher)
        try {
            backgroundScope.launch {
                try {
                    room.localParticipant.setMicrophoneEnabled(true)
                } catch (_: Exception) {
                }
            }
            backgroundScope.launch {
                try {
                    room.localParticipant.setMicrophoneEnabled(true)
                } catch (_: Exception) {
                }
            }

            standardTestDispatcher.scheduler.advanceTimeBy(1.seconds.inWholeMilliseconds)
            assertEquals(1, wsFactory.ws.sentRequests.size)
        } finally {
            backgroundScope.cancel()
        }
    }

    @Test
    fun setTrackEnabledIsSynchronizedMultipleSource() = runTest {
        connect()

        MockCameraProvider.register()
        val context = ApplicationProvider.getApplicationContext<Context>()
        val shadowApplication = Shadows.shadowOf(context as Application)
        shadowApplication.grantPermissions(Manifest.permission.RECORD_AUDIO, Manifest.permission.CAMERA)
        wsFactory.unregisterSignalRequestHandler(wsFactory.defaultSignalRequestHandler)
        wsFactory.ws.clearRequests()

        val standardTestDispatcher = StandardTestDispatcher()
        val backgroundScope = CoroutineScope(coroutineContext + Job() + standardTestDispatcher)
        try {
            backgroundScope.launch {
                try {
                    room.localParticipant.setMicrophoneEnabled(true)
                } catch (_: Exception) {
                }
            }
            backgroundScope.launch {
                try {
                    room.localParticipant.setCameraEnabled(true)
                } catch (_: Exception) {
                }
            }

            standardTestDispatcher.scheduler.advanceTimeBy(1.seconds.inWholeMilliseconds)

            assertEquals(2, wsFactory.ws.sentRequests.size)
        } finally {
            backgroundScope.cancel()
        }
    }

    @Test
    fun connectWithAudioDoesNotStopConcurrentlyEnabledMic() = runTest {
        val context = ApplicationProvider.getApplicationContext<Context>()
        val shadowApplication = Shadows.shadowOf(context as Application)
        shadowApplication.grantPermissions(Manifest.permission.RECORD_AUDIO)

        // Withhold the add track response so the connect job's audio publish
        // is still in flight when the room state flips to CONNECTED.
        var deferredAddTrack: LivekitRtc.AddTrackRequest? = null
        wsFactory.registerSignalRequestHandler { request ->
            if (request.hasAddTrack() && deferredAddTrack == null) {
                deferredAddTrack = request.addTrack
                true
            } else {
                false
            }
        }

        // Mirrors apps that enable the mic as soon as the room reports connected.
        var micEnableResult: Boolean? = null
        val micJob = launch {
            room::state.flow
                .takeWhile { it != Room.State.CONNECTED }
                .collect()
            micEnableResult = room.localParticipant.setMicrophoneEnabled(true)
        }

        val connectJob = launch {
            room.connect(
                url = TestData.EXAMPLE_URL,
                token = "",
                options = ConnectOptions(audio = true),
            )
        }
        prepareSignal(TestData.JOIN)
        runCurrent()
        assertNotNull(deferredAddTrack)

        connectPeerConnection()
        runCurrent()

        // Deliver the deferred response, letting the connect job's publish finish.
        wsFactory.receiveMessage(
            with(LivekitRtc.SignalResponse.newBuilder()) {
                trackPublished = with(LivekitRtc.TrackPublishedResponse.newBuilder()) {
                    cid = deferredAddTrack!!.cid
                    track = TestData.LOCAL_AUDIO_TRACK
                    build()
                }
                build()
            },
        )
        runCurrent()
        connectJob.join()
        micJob.join()

        assertEquals(true, micEnableResult)
        val pub = room.localParticipant.getTrackPublication(Track.Source.MICROPHONE)
        assertNotNull(pub)
        assertFalse(pub!!.muted)
        assertTrue(pub.track?.enabled == true)
    }

    @Test
    fun publishVideoTrackRequest() = runTest {
        connect()
        wsFactory.ws.clearRequests()
        val videoTrack = createLocalTrack()
        val publishOptions = VideoTrackPublishOptions(
            name = "name",
            source = Track.Source.SCREEN_SHARE,
            stream = "stream_id",
        )
        room.localParticipant.publishVideoTrack(videoTrack, publishOptions)

        // Verify the add track request gets the proper publish options set.
        val requestString = wsFactory.ws.sentRequests.first().toPBByteString()
        val sentRequest = LivekitRtc.SignalRequest.newBuilder()
            .mergeFrom(requestString)
            .build()

        assertTrue(sentRequest.hasAddTrack())
        assertEquals(publishOptions.name, sentRequest.addTrack.name)
        assertEquals(publishOptions.source?.toProto(), sentRequest.addTrack.source)
        assertEquals(publishOptions.stream, sentRequest.addTrack.stream)
    }

    @Test
    fun unpublishStopsVideoTransceiver() = runTest {
        connect()
        val videoTrack = createLocalTrack()
        room.localParticipant.publishVideoTrack(videoTrack)

        val transceiver = getPublisherPeerConnection().transceivers.first()
        room.localParticipant.unpublishTrack(videoTrack)

        Mockito.verify(transceiver).stopInternal()
    }

    @Test
    fun unpublishStopsBackupCodecTransceivers() = runTest {
        room.videoTrackPublishDefaults = room.videoTrackPublishDefaults.copy(
            videoCodec = VideoCodec.VP9.codecName,
            scalabilityMode = "L3T3",
            backupCodec = BackupVideoCodec(codec = VideoCodec.VP8.codecName),
        )

        connect()
        val videoTrack = createLocalTrack()
        room.localParticipant.publishVideoTrack(videoTrack)

        receiveSubscribedQualityUpdate(room.localParticipant.videoTrackPublications.first().first.sid)

        val transceivers = getPublisherPeerConnection().transceivers
        assertEquals(2, transceivers.size)

        room.localParticipant.unpublishTrack(videoTrack)

        transceivers.forEach { Mockito.verify(it).stopInternal() }
    }

    @Test
    fun republishAfterBackupCodecUnpublishCreatesNewBackupTransceiver() = runTest {
        room.videoTrackPublishDefaults = room.videoTrackPublishDefaults.copy(
            videoCodec = VideoCodec.VP9.codecName,
            scalabilityMode = "L3T3",
            backupCodec = BackupVideoCodec(codec = VideoCodec.VP8.codecName),
        )

        connect()
        val videoTrack = createLocalTrack()
        room.localParticipant.publishVideoTrack(videoTrack)

        receiveSubscribedQualityUpdate(room.localParticipant.videoTrackPublications.first().first.sid)
        assertEquals(2, getPublisherPeerConnection().transceivers.size)

        room.localParticipant.unpublishTrack(videoTrack, stopOnUnpublish = false)
        room.localParticipant.publishVideoTrack(videoTrack)
        receiveSubscribedQualityUpdate(room.localParticipant.videoTrackPublications.first().first.sid)

        assertEquals(4, getPublisherPeerConnection().transceivers.size)
    }

    @Test
    fun addSimulcastTrackForAlreadyAddedCodecIsNoOp() = runTest {
        val videoTrack = createLocalTrack()

        val first = videoTrack.addSimulcastTrack(VideoCodec.VP8, emptyList())
        val second = videoTrack.addSimulcastTrack(VideoCodec.VP8, emptyList())

        assertNotNull(first)
        assertNull(second)
    }

    @Test
    fun duplicateSubscribedQualityUpdateDoesNotRepublishBackupCodec() = runTest {
        room.videoTrackPublishDefaults = room.videoTrackPublishDefaults.copy(
            videoCodec = VideoCodec.VP9.codecName,
            scalabilityMode = "L3T3",
            backupCodec = BackupVideoCodec(codec = VideoCodec.VP8.codecName),
        )

        connect()
        val videoTrack = createLocalTrack()
        room.localParticipant.publishVideoTrack(videoTrack)

        val trackSid = room.localParticipant.videoTrackPublications.first().first.sid
        receiveSubscribedQualityUpdate(trackSid)
        receiveSubscribedQualityUpdate(trackSid)

        assertEquals(2, getPublisherPeerConnection().transceivers.size)
    }

    /**
     * A disconnect aborts a backup codec's AddTrack that is still pending. The backup publish runs
     * on the participant's scope; its failure must end there, not in the app's uncaught exception
     * handler.
     */
    @Test
    fun abortedBackupCodecPublishDoesNotCrash() = runTest {
        room.videoTrackPublishDefaults = room.videoTrackPublishDefaults.copy(
            videoCodec = VideoCodec.VP9.codecName,
            scalabilityMode = "L3T3",
            backupCodec = BackupVideoCodec(codec = VideoCodec.VP8.codecName),
        )
        connect()
        val videoTrack = createLocalTrack()
        room.localParticipant.publishVideoTrack(videoTrack)
        // Leave the backup codec's AddTrack (the only one that carries the publication's sid) unanswered.
        var swallowedBackupAddTrack = false
        wsFactory.registerSignalRequestHandler { request ->
            val isBackupAddTrack = request.hasAddTrack() && request.addTrack.sid.isNotEmpty()
            swallowedBackupAddTrack = swallowedBackupAddTrack || isBackupAddTrack
            isBackupAddTrack
        }
        receiveSubscribedQualityUpdate(room.localParticipant.videoTrackPublications.first().first.sid)
        assertTrue(swallowedBackupAddTrack)

        room.disconnect()

        assertEquals(Room.State.DISCONNECTED, room.state)
    }

    /**
     * A backup codec publish that fails while the session is up, here because libwebrtc refuses its
     * sender, is contained in the same way. Unlike an abort by the session's end, that is unexpected,
     * so it is reported.
     */
    @Test
    fun failedBackupCodecPublishIsReported() = runTest {
        room.videoTrackPublishDefaults = room.videoTrackPublishDefaults.copy(
            videoCodec = VideoCodec.VP9.codecName,
            scalabilityMode = "L3T3",
            backupCodec = BackupVideoCodec(codec = VideoCodec.VP8.codecName),
        )
        connect()
        assertTrue(room.localParticipant.publishVideoTrack(createLocalTrack()))
        val publisher = getPublisherPeerConnection()
        publisher.addTransceiverError = IllegalStateException("The backup codec's sender was refused")
        sdkFailures.expect("LocalParticipant.backupCodec")

        receiveSubscribedQualityUpdate(room.localParticipant.videoTrackPublications.first().first.sid)

        assertEquals(1, publisher.transceivers.size)
        assertEquals(Room.State.CONNECTED, room.state)
    }

    @Test
    fun disposeDisposesVideoSource() {
        val source = mock(VideoSource::class.java)
        val videoTrack = createLocalTrack(source = source)

        videoTrack.dispose()

        Mockito.verify(source).dispose()
    }

    @Test
    fun unpublishSurvivesInvalidatedTransceiver() = runTest {
        connect()
        val videoTrack = createLocalTrack()
        room.localParticipant.publishVideoTrack(videoTrack)

        // Simulate a wrapper invalidated by an intervening getTransceivers()/getSenders() call,
        // which disposes all previously returned transceiver objects.
        val transceiver = getPublisherPeerConnection().transceivers.first()
        whenever(transceiver.isStopped).thenThrow(IllegalStateException("RtpTransceiver has been disposed."))

        room.localParticipant.unpublishTrack(videoTrack)

        assertEquals(0, room.localParticipant.videoTrackPublications.size)
    }

    @Test
    fun disposeIsIdempotent() {
        val source = mock(VideoSource::class.java)
        val videoTrack = createLocalTrack(source = source)

        videoTrack.dispose()
        videoTrack.dispose()

        Mockito.verify(source, Mockito.times(1)).dispose()
    }

    @Test
    fun startCaptureAfterDisposeIsIgnored() {
        val capturer = mock(VideoCapturer::class.java)
        val videoTrack = createLocalTrack(capturer = capturer)

        videoTrack.dispose()
        videoTrack.startCapture()

        Mockito.verify(capturer, Mockito.never()).startCapture(Mockito.anyInt(), Mockito.anyInt(), Mockito.anyInt())
    }

    @Test
    fun updateMetadata() = runTest {
        connect()
        val newMetadata = "new_metadata"
        wsFactory.ws.clearRequests()

        room.localParticipant.updateMetadata(newMetadata)

        val requestString = wsFactory.ws.sentRequests.first().toPBByteString()
        val sentRequest = LivekitRtc.SignalRequest.newBuilder()
            .mergeFrom(requestString)
            .build()

        assertTrue(sentRequest.hasUpdateMetadata())
        assertEquals(newMetadata, sentRequest.updateMetadata.metadata)
    }

    @Test
    fun updateAttributes() = runTest {
        connect()
        wsFactory.ws.clearRequests()

        val newAttributes = mapOf("attribute" to "changedValue")
        room.localParticipant.updateAttributes(newAttributes)

        val requestString = wsFactory.ws.sentRequests.first().toPBByteString()
        val sentRequest = LivekitRtc.SignalRequest.newBuilder()
            .mergeFrom(requestString)
            .build()

        assertTrue(sentRequest.hasUpdateMetadata())
        assertEquals(newAttributes, sentRequest.updateMetadata.attributesMap)
    }

    @Test
    fun participantMetadataChanged() = runTest {
        connect()

        val roomEventsCollector = EventCollector(room.events, coroutineRule.scope)
        val participantEventsCollector = EventCollector(room.localParticipant.events, coroutineRule.scope)

        wsFactory.listener.onMessage(
            wsFactory.ws,
            TestData.LOCAL_PARTICIPANT_METADATA_CHANGED.toOkioByteString(),
        )

        val roomEvents = roomEventsCollector.stopCollecting()
        val participantEvents = participantEventsCollector.stopCollecting()

        val localParticipant = room.localParticipant
        val updateData = TestData.REMOTE_PARTICIPANT_METADATA_CHANGED.update.getParticipants(0)
        assertEquals(updateData.metadata, localParticipant.metadata)
        assertEquals(updateData.name, localParticipant.name)

        assertIsClassList(
            listOf(
                RoomEvent.ParticipantMetadataChanged::class.java,
                RoomEvent.ParticipantNameChanged::class.java,
                RoomEvent.ParticipantAttributesChanged::class.java,
            ),
            roomEvents,
        )

        assertIsClassList(
            listOf(
                ParticipantEvent.MetadataChanged::class.java,
                ParticipantEvent.NameChanged::class.java,
                ParticipantEvent.AttributesChanged::class.java,
            ),
            participantEvents,
        )
    }

    private fun receiveSubscribedQualityUpdate(trackSid: String) {
        wsFactory.receiveMessage(
            with(LivekitRtc.SignalResponse.newBuilder()) {
                subscribedQualityUpdate = with(LivekitRtc.SubscribedQualityUpdate.newBuilder()) {
                    this.trackSid = trackSid
                    addAllSubscribedCodecs(
                        listOf("vp9", "vp8").map { codecName ->
                            with(SubscribedCodec.newBuilder()) {
                                codec = codecName
                                addQualities(
                                    SubscribedQuality.newBuilder()
                                        .setQuality(LivekitModels.VideoQuality.HIGH)
                                        .setEnabled(true)
                                        .build(),
                                )
                                build()
                            }
                        },
                    )
                    build()
                }
                build().toOkioByteString()
            },
        )
    }

    private fun createLocalTrack(
        width: Int = 1280,
        height: Int = 720,
        isScreencast: Boolean = false,
        source: VideoSource = mock(VideoSource::class.java),
        capturer: VideoCapturer = MockVideoCapturer(),
    ) = LocalVideoTrack(
        capturer = capturer,
        source = source,
        name = "",
        options = LocalVideoTrackOptions(
            isScreencast = isScreencast,
            deviceId = null,
            position = null,
            captureParams = VideoCaptureParameter(width = width, height = height, maxFps = 30),
        ),
        rtcTrack = MockVideoStreamTrack(),
        peerConnectionFactory = component.peerConnectionFactory(),
        context = context,
        eglBase = MockEglBase(),
        defaultsManager = DefaultsManager(),
        trackFactory = mock(LocalVideoTrack.Factory::class.java),
        rtcThreadToken = MockRTCThreadToken(),
    )

    @Test
    fun publishSimulcastDefaultLayers() = runTest {
        connect()

        val wsFactory = component.websocketFactory()
        wsFactory.ws.clearRequests()
        room.localParticipant.publishVideoTrack(track = createLocalTrack(width = 1280, height = 720))

        testScheduler.advanceUntilIdle()

        val sentRequests = wsFactory.ws.sentRequests
        assertEquals(1, sentRequests.size)

        assertTrue(
            sentRequests.any { requestString ->
                val sentRequest = LivekitRtc.SignalRequest.newBuilder()
                    .mergeFrom(requestString.toPBByteString())
                    .build()

                if (sentRequest.hasAddTrack()) {
                    val addTrackRequest = sentRequest.addTrack
                    println(addTrackRequest)
                    if (addTrackRequest.type == LivekitModels.TrackType.VIDEO) {
                        val layerList = addTrackRequest.layersList
                        var correctLayers = layerList.size == 3
                        correctLayers = correctLayers && layerList.any { layer ->
                            // original
                            layer.quality == LivekitModels.VideoQuality.HIGH &&
                                layer.bitrate == VideoPreset169.H720.encoding.maxBitrate &&
                                layer.height == 720 &&
                                layer.width == 1280
                        }
                        correctLayers = correctLayers && layerList.any { layer ->
                            // default H360
                            layer.quality == LivekitModels.VideoQuality.MEDIUM &&
                                layer.bitrate == VideoPreset169.H360.encoding.maxBitrate &&
                                layer.height == VideoPreset169.H360.capture.height &&
                                layer.width == VideoPreset169.H360.capture.width
                        }
                        correctLayers = correctLayers && layerList.any { layer ->
                            // default H180
                            layer.quality == LivekitModels.VideoQuality.LOW &&
                                layer.bitrate == VideoPreset169.H180.encoding.maxBitrate &&
                                layer.height == VideoPreset169.H180.capture.height &&
                                layer.width == VideoPreset169.H180.capture.width
                        }
                        return@any correctLayers
                    }
                }
                return@any false
            },
        )
    }

    @Test
    fun publishSimulcastCustomLayers() = runTest {
        room.videoTrackPublishDefaults = room.videoTrackPublishDefaults.copy(
            simulcastLayers = listOf(VideoPreset169.H540, VideoPreset169.H90),
        )
        connect()

        val wsFactory = component.websocketFactory()
        wsFactory.ws.clearRequests()
        room.localParticipant.publishVideoTrack(track = createLocalTrack(width = 1920, height = 1080))

        testScheduler.advanceUntilIdle()

        val sentRequests = wsFactory.ws.sentRequests
        assertEquals(1, sentRequests.size)

        assertTrue(
            sentRequests.any { requestString ->
                val sentRequest = LivekitRtc.SignalRequest.newBuilder()
                    .mergeFrom(requestString.toPBByteString())
                    .build()

                if (sentRequest.hasAddTrack()) {
                    val addTrackRequest = sentRequest.addTrack
                    println(addTrackRequest)
                    if (addTrackRequest.type == LivekitModels.TrackType.VIDEO) {
                        val layerList = addTrackRequest.layersList
                        var correctLayers = layerList.size == 3
                        correctLayers = correctLayers && layerList.any { layer ->
                            layer.quality == LivekitModels.VideoQuality.HIGH &&
                                layer.bitrate == VideoPreset169.H1080.encoding.maxBitrate &&
                                layer.height == VideoPreset169.H1080.capture.height &&
                                layer.width == VideoPreset169.H1080.capture.width
                        }
                        correctLayers = correctLayers && layerList.any { layer ->
                            layer.quality == LivekitModels.VideoQuality.MEDIUM &&
                                layer.bitrate == VideoPreset169.H540.encoding.maxBitrate &&
                                layer.height == VideoPreset169.H540.capture.height &&
                                layer.width == VideoPreset169.H540.capture.width
                        }
                        correctLayers = correctLayers && layerList.any { layer ->
                            layer.quality == LivekitModels.VideoQuality.LOW &&
                                layer.bitrate == VideoPreset169.H90.encoding.maxBitrate &&
                                layer.height == VideoPreset169.H90.capture.height &&
                                layer.width == VideoPreset169.H90.capture.width
                        }
                        return@any correctLayers
                    }
                }
                return@any false
            },
        )
    }

    @Test
    fun publishSimulcastLargerLayersIgnored() = runTest {
        room.videoTrackPublishDefaults = room.videoTrackPublishDefaults.copy(
            simulcastLayers = listOf(VideoPreset169.H1080, VideoPreset169.H90),
        )
        connect()

        val wsFactory = component.websocketFactory()
        wsFactory.ws.clearRequests()
        room.localParticipant.publishVideoTrack(track = createLocalTrack(width = VideoPreset169.H540.capture.width, height = VideoPreset169.H540.capture.height))

        testScheduler.advanceUntilIdle()

        val sentRequests = wsFactory.ws.sentRequests
        assertEquals(1, sentRequests.size)

        assertTrue(
            sentRequests.any { requestString ->
                val sentRequest = LivekitRtc.SignalRequest.newBuilder()
                    .mergeFrom(requestString.toPBByteString())
                    .build()

                if (sentRequest.hasAddTrack()) {
                    val addTrackRequest = sentRequest.addTrack
                    println(addTrackRequest)
                    if (addTrackRequest.type == LivekitModels.TrackType.VIDEO) {
                        val layerList = addTrackRequest.layersList
                        assertEquals(2, layerList.size)

                        assertTrue(layerList.none { layer -> layer.quality == LivekitModels.VideoQuality.HIGH })
                        assertTrue(
                            layerList.any { layer ->
                                layer.quality == LivekitModels.VideoQuality.MEDIUM &&
                                    layer.bitrate == VideoPreset169.H540.encoding.maxBitrate &&
                                    layer.height == VideoPreset169.H540.capture.height &&
                                    layer.width == VideoPreset169.H540.capture.width
                            },
                        )
                        assertTrue(
                            layerList.any { layer ->
                                layer.quality == LivekitModels.VideoQuality.LOW &&
                                    layer.bitrate == VideoPreset169.H90.encoding.maxBitrate &&
                                    layer.height == VideoPreset169.H90.capture.height &&
                                    layer.width == VideoPreset169.H90.capture.width
                            },
                        )
                        return@any true
                    }
                }
                return@any false
            },
        )
    }

    @Test
    fun publishScreencastDefaultLayers() = runTest {
        connect()

        val wsFactory = component.websocketFactory()
        wsFactory.ws.clearRequests()
        room.localParticipant.publishVideoTrack(track = createLocalTrack(width = 1280, height = 720, isScreencast = true))

        testScheduler.advanceUntilIdle()

        val sentRequests = wsFactory.ws.sentRequests
        assertEquals(1, sentRequests.size)

        assertTrue(
            sentRequests.any { requestString ->
                val sentRequest = LivekitRtc.SignalRequest.newBuilder()
                    .mergeFrom(requestString.toPBByteString())
                    .build()

                if (sentRequest.hasAddTrack()) {
                    val addTrackRequest = sentRequest.addTrack
                    println(addTrackRequest)
                    if (addTrackRequest.type == LivekitModels.TrackType.VIDEO) {
                        val layerList = addTrackRequest.layersList
                        assertEquals(2, layerList.size)
                        assertTrue(
                            layerList.any { layer ->
                                // original
                                layer.quality == LivekitModels.VideoQuality.MEDIUM &&
                                    layer.bitrate == ScreenSharePresets.ORIGINAL.encoding.maxBitrate &&
                                    layer.height == 720 &&
                                    layer.width == 1280
                            },
                        )
                        assertTrue(
                            layerList.any { layer ->
                                // default simulcast layer
                                layer.quality == LivekitModels.VideoQuality.LOW &&
                                    layer.bitrate == ScreenSharePresets.ORIGINAL.encoding.maxBitrate / 40 &&
                                    layer.height == 720 / 2 &&
                                    layer.width == 1280 / 2
                            },
                        )
                        return@any true
                    }
                }
                return@any false
            },
        )
    }

    @Test
    fun publishSetCodecPreferencesH264() = runTest {
        room.videoTrackPublishDefaults = room.videoTrackPublishDefaults.copy(videoCodec = "h264")
        connect()

        room.localParticipant.publishVideoTrack(track = createLocalTrack())

        val peerConnection = getPublisherPeerConnection()
        val transceiver = peerConnection.transceivers.first()

        Mockito.verify(transceiver).setCodecPreferences(
            argThat { codecs ->
                val preferredCodec = codecs.first()
                return@argThat preferredCodec.name.lowercase() == "h264" &&
                    preferredCodec.parameters["profile-level-id"] == "42e01f"
            },
        )
    }

    @Test
    fun publishSetCodecPreferencesVP8() = runTest {
        room.videoTrackPublishDefaults = room.videoTrackPublishDefaults.copy(videoCodec = "vp8")
        connect()

        room.localParticipant.publishVideoTrack(track = createLocalTrack())

        val peerConnection = getPublisherPeerConnection()
        val transceiver = peerConnection.transceivers.first()

        Mockito.verify(transceiver).setCodecPreferences(
            argThat { codecs ->
                val preferredCodec = codecs.first()
                return@argThat preferredCodec.name.lowercase() == "vp8"
            },
        )
    }

    @Test
    fun publishSvcCodec() = runTest {
        room.videoTrackPublishDefaults = room.videoTrackPublishDefaults.copy(
            videoCodec = VideoCodec.VP9.codecName,
            scalabilityMode = "L3T3",
            backupCodec = BackupVideoCodec(codec = VideoCodec.VP8.codecName),
        )

        connect()
        wsFactory.ws.clearRequests()
        room.localParticipant.publishVideoTrack(track = createLocalTrack())

        // Expect add track request to contain both primary and backup
        assertEquals(1, wsFactory.ws.sentRequests.size)

        val requestString = wsFactory.ws.sentRequests[0]
        val signalRequest = LivekitRtc.SignalRequest.newBuilder()
            .mergeFrom(requestString.toPBByteString())
            .build()
        assertTrue(signalRequest.hasAddTrack())

        val addTrackRequest = signalRequest.addTrack
        assertEquals(2, addTrackRequest.simulcastCodecsList.size)

        val vp9Codec = addTrackRequest.simulcastCodecsList[0]
        assertEquals("vp9", vp9Codec.codec)

        val vp8Codec = addTrackRequest.simulcastCodecsList[1]
        assertEquals("vp8", vp8Codec.codec)

        val publisherConn = getPublisherPeerConnection()

        assertEquals(1, publisherConn.transceivers.size)
        Mockito.verify(publisherConn.transceivers.first()).setCodecPreferences(
            argThat { codecs ->
                val preferredCodec = codecs.first()
                return@argThat preferredCodec.name.lowercase() == "vp9"
            },
        )

        // Ensure the newly subscribed vp8 codec gets added as a new transceiver.
        wsFactory.receiveMessage(
            with(LivekitRtc.SignalResponse.newBuilder()) {
                subscribedQualityUpdate = with(LivekitRtc.SubscribedQualityUpdate.newBuilder()) {
                    trackSid = room.localParticipant.videoTrackPublications.first().first.sid
                    addAllSubscribedCodecs(
                        listOf(
                            with(SubscribedCodec.newBuilder()) {
                                codec = "vp9"
                                addAllQualities(
                                    listOf(
                                        SubscribedQuality.newBuilder()
                                            .setQuality(LivekitModels.VideoQuality.HIGH)
                                            .setEnabled(true)
                                            .build(),
                                        SubscribedQuality.newBuilder()
                                            .setQuality(LivekitModels.VideoQuality.MEDIUM)
                                            .setEnabled(true)
                                            .build(),
                                        SubscribedQuality.newBuilder()
                                            .setQuality(LivekitModels.VideoQuality.LOW)
                                            .setEnabled(true)
                                            .build(),
                                    ),
                                )
                                build()
                            },
                            with(SubscribedCodec.newBuilder()) {
                                codec = "vp8"
                                addAllQualities(
                                    listOf(
                                        SubscribedQuality.newBuilder()
                                            .setQuality(LivekitModels.VideoQuality.HIGH)
                                            .setEnabled(true)
                                            .build(),
                                        SubscribedQuality.newBuilder()
                                            .setQuality(LivekitModels.VideoQuality.MEDIUM)
                                            .setEnabled(true)
                                            .build(),
                                        SubscribedQuality.newBuilder()
                                            .setQuality(LivekitModels.VideoQuality.LOW)
                                            .setEnabled(true)
                                            .build(),
                                    ),
                                )
                                build()
                            },
                        ),
                    )
                    build()
                }
                build().toOkioByteString()
            },
        )

        assertEquals(2, publisherConn.transceivers.size)
        Mockito.verify(publisherConn.transceivers.last()).setCodecPreferences(
            argThat { codecs ->
                val preferredCodec = codecs.first()
                return@argThat preferredCodec.name.lowercase() == "vp8"
            },
        )
    }

    @Test
    fun publishDegradationPreferences() = runTest {
        val preference = RtpParameters.DegradationPreference.DISABLED
        room.videoTrackPublishDefaults = room.videoTrackPublishDefaults.copy(degradationPreference = preference)
        connect()

        room.localParticipant.publishVideoTrack(track = createLocalTrack())

        val peerConnection = getPublisherPeerConnection()
        val transceiver = peerConnection.transceivers.first()

        assertEquals(preference, transceiver.sender.parameters.degradationPreference)
    }

    @Test
    fun publishCameraUsesDefaultDegradationPreference() = runTest {
        connect()

        room.localParticipant.publishVideoTrack(track = createLocalTrack())

        val peerConnection = getPublisherPeerConnection()
        val transceiver = peerConnection.transceivers.first()

        assertEquals(
            RtpParameters.DegradationPreference.MAINTAIN_FRAMERATE,
            transceiver.sender.parameters.degradationPreference,
        )
    }

    @Test
    fun publishScreenShareUsesDefaultDegradationPreference() = runTest {
        connect()

        room.localParticipant.publishVideoTrack(track = createLocalTrack(isScreencast = true))

        val peerConnection = getPublisherPeerConnection()
        val transceiver = peerConnection.transceivers.first()

        assertEquals(
            RtpParameters.DegradationPreference.MAINTAIN_RESOLUTION,
            transceiver.sender.parameters.degradationPreference,
        )
    }

    @Test
    fun publishOtherSourceUsesBalancedDegradationPreference() = runTest {
        connect()

        room.localParticipant.publishVideoTrack(
            track = createLocalTrack(),
            options = VideoTrackPublishOptions(
                null,
                room.videoTrackPublishDefaults,
                source = Track.Source.UNKNOWN,
            ),
        )

        val peerConnection = getPublisherPeerConnection()
        val transceiver = peerConnection.transceivers.first()

        assertEquals(
            RtpParameters.DegradationPreference.BALANCED,
            transceiver.sender.parameters.degradationPreference,
        )
    }

    @Test
    fun backupCodecUsesSameDefaultDegradationPreferenceAsPrimary() = runTest {
        room.videoTrackPublishDefaults = room.videoTrackPublishDefaults.copy(
            videoCodec = VideoCodec.VP9.codecName,
            scalabilityMode = "L3T3",
            backupCodec = BackupVideoCodec(codec = VideoCodec.VP8.codecName),
        )

        connect()
        room.localParticipant.publishVideoTrack(track = createLocalTrack())

        receiveSubscribedQualityUpdate(room.localParticipant.videoTrackPublications.first().first.sid)

        val transceivers = getPublisherPeerConnection().transceivers
        assertEquals(2, transceivers.size)

        // Both the primary and the backup codec sender must resolve to the same preference,
        // otherwise the two encoders adapt along different axes off a shared video source.
        transceivers.forEach { transceiver ->
            assertEquals(
                RtpParameters.DegradationPreference.MAINTAIN_FRAMERATE,
                transceiver.sender.parameters.degradationPreference,
            )
        }
    }

    @Test
    fun backupCodecUsesScreenShareDefaultDegradationPreference() = runTest {
        room.screenShareTrackPublishDefaults = room.screenShareTrackPublishDefaults.copy(
            videoCodec = VideoCodec.VP9.codecName,
            backupCodec = BackupVideoCodec(codec = VideoCodec.VP8.codecName),
        )

        connect()
        room.localParticipant.publishVideoTrack(track = createLocalTrack(isScreencast = true))

        receiveSubscribedQualityUpdate(room.localParticipant.videoTrackPublications.first().first.sid)

        val transceivers = getPublisherPeerConnection().transceivers
        assertEquals(2, transceivers.size)

        transceivers.forEach { transceiver ->
            assertEquals(
                RtpParameters.DegradationPreference.MAINTAIN_RESOLUTION,
                transceiver.sender.parameters.degradationPreference,
            )
        }
    }

    @Test
    fun backupCodecUsesExplicitDegradationPreference() = runTest {
        val preference = RtpParameters.DegradationPreference.DISABLED
        room.videoTrackPublishDefaults = room.videoTrackPublishDefaults.copy(
            videoCodec = VideoCodec.VP9.codecName,
            scalabilityMode = "L3T3",
            backupCodec = BackupVideoCodec(codec = VideoCodec.VP8.codecName),
            degradationPreference = preference,
        )

        connect()
        room.localParticipant.publishVideoTrack(track = createLocalTrack())

        receiveSubscribedQualityUpdate(room.localParticipant.videoTrackPublications.first().first.sid)

        val transceivers = getPublisherPeerConnection().transceivers
        assertEquals(2, transceivers.size)

        transceivers.forEach { transceiver ->
            assertEquals(preference, transceiver.sender.parameters.degradationPreference)
        }
    }

    @Test
    fun backupCodecDegradationPreferenceFollowsExplicitSourceNotScreencastFlag() = runTest {
        room.videoTrackPublishDefaults = room.videoTrackPublishDefaults.copy(
            videoCodec = VideoCodec.VP9.codecName,
            backupCodec = BackupVideoCodec(codec = VideoCodec.VP8.codecName),
        )

        connect()
        // A screencast-backed track deliberately published as a camera source: both senders
        // must follow the declared source rather than letting the backup fall back to the
        // native source's is_screencast flag.
        room.localParticipant.publishVideoTrack(
            track = createLocalTrack(isScreencast = true),
            options = VideoTrackPublishOptions(
                null,
                room.videoTrackPublishDefaults,
                source = Track.Source.CAMERA,
            ),
        )

        receiveSubscribedQualityUpdate(room.localParticipant.videoTrackPublications.first().first.sid)

        val transceivers = getPublisherPeerConnection().transceivers
        assertEquals(2, transceivers.size)

        transceivers.forEach { transceiver ->
            assertEquals(
                RtpParameters.DegradationPreference.MAINTAIN_FRAMERATE,
                transceiver.sender.parameters.degradationPreference,
            )
        }
    }

    @Test
    fun lackOfPublishPermissionReturnsFalse() = runTest {
        val noCanPublishJoin = with(TestData.JOIN.toBuilder()) {
            join = with(join.toBuilder()) {
                participant = with(participant.toBuilder()) {
                    permission = with(permission.toBuilder()) {
                        canPublish = false
                        build()
                    }
                    build()
                }
                build()
            }
            build()
        }
        connect(noCanPublishJoin)

        assertFalse(room.localParticipant.publishVideoTrack(createLocalTrack()))
    }

    @Test
    fun publishWithNoResponseReturnFalseWithoutException() = runTest {
        connect()

        wsFactory.unregisterSignalRequestHandler(wsFactory.defaultSignalRequestHandler)
        var didThrow = false
        var success: Boolean? = null
        launch {
            try {
                success = room.localParticipant.publishVideoTrack(createLocalTrack())
            } catch (e: TrackException.PublishException) {
                didThrow = true
            } catch (e: Exception) {
                didThrow = true
            }
        }

        coroutineRule.dispatcher.scheduler.advanceUntilIdle()
        assertTrue(!didThrow)
        assertTrue(success != null)
        assertFalse(success!!)
    }

    /**
     * Starts a full reconnect and stops where it waits for the rejoin's JoinResponse: the old
     * transport is gone and the new publisher does not exist yet.
     */
    private suspend fun TestScope.enterFullReconnectRejoinWindow() {
        room.setReconnectionType(ReconnectType.FORCE_FULL_RECONNECT)
        connect()
        disconnectPeerConnection()
        testScheduler.advanceTimeBy(1000)
        val engine = component.rtcEngine()
        assertNull(engine.publisher)
        assertEquals(ConnectionState.RECONNECTING, engine.connectionState)
    }

    /**
     * Refused like a publish without a connection, before it starts the microphone or queues an
     * AddTrack that the rejoin would then send.
     */
    @Test
    fun publishWithoutPublisherDuringFullReconnectIsRefused() = runTest {
        enterFullReconnectRejoinWindow()
        val recorder = component.audioRecordPrewarmer()
        val prewarmsBefore = recorder.prewarmCount
        val track = room.localParticipant.createAudioTrack()

        assertFalse(room.localParticipant.publishAudioTrack(track))

        assertEquals(prewarmsBefore, recorder.prewarmCount)
        assertTrue(component.rtcEngine().client.queuedRequestsForTest().none { it.hasAddTrack() })
    }

    @Test
    fun publishVideoWithoutPublisherDuringFullReconnectIsRefused() = runTest {
        enterFullReconnectRejoinWindow()

        assertFalse(room.localParticipant.publishVideoTrack(createLocalTrack()))

        assertTrue(component.rtcEngine().client.queuedRequestsForTest().none { it.hasAddTrack() })
    }

    /**
     * A cancelled publish ends as a cancellation, never with another exception: in a scope
     * without a handler, such as the engine's, any other exception ends the app.
     */
    @Test
    fun cancelledPublishWithoutPublisherEndsAsCancellation() = runTest {
        enterFullReconnectRejoinWindow()
        val track = room.localParticipant.createAudioTrack()
        val cid = track.rtcTrack.id()
        val uncaught = Collections.synchronizedList(mutableListOf<Throwable>())
        val engineLikeScope = CoroutineScope(
            coroutineRule.dispatcher + SupervisorJob() + CoroutineExceptionHandler { _, e -> uncaught += e },
        )
        val outcome = AtomicReference<Any>()
        try {
            engineLikeScope.launch {
                coroutineContext.job.cancel()
                try {
                    outcome.set(room.localParticipant.publishAudioTrack(track))
                } catch (e: CancellationException) {
                    outcome.set(e)
                    throw e
                }
            }.join()

            assertEquals(emptyList<Throwable>(), uncaught.toList())
            assertTrue("Expected a cancellation, got ${outcome.get()}", outcome.get() is CancellationException)
            val engine = component.rtcEngine()
            assertTrue(engine.client.queuedRequestsForTest().none { it.hasAddTrack() && it.addTrack.cid == cid })

            // The rejoin replays whatever is still queued onto the new socket.
            reconnectWebsocket()
            runCurrent()
            assertNotNull(engine.publisher)
            assertTrue(wsFactory.ws.sentSignalRequests().none { it.hasAddTrack() && it.addTrack.cid == cid })
        } finally {
            engineLikeScope.cancel()
        }
    }

    /**
     * Brings a full reconnect that is waiting for its rejoin to its end: the JoinResponse, both
     * transports connected, and the republish of what was parked.
     */
    private fun TestScope.completeFullReconnectRejoin() {
        reconnectWebsocket()
        getPublisherPeerConnection().moveToIceConnectionState(PeerConnection.IceConnectionState.CONNECTED)
        connectPeerConnection()
        advanceUntilIdle()
    }

    /**
     * An enable refused while a full reconnect rejoins must leave the parked microphone track
     * running: the reconnect republishes that very track, and a stopped one would publish silence.
     */
    @Test
    fun refusedMicrophoneEnableLeavesTheParkedTrackRunning() = runTest {
        room.setReconnectionType(ReconnectType.FORCE_FULL_RECONNECT)
        connect()
        assertTrue(room.localParticipant.setMicrophoneEnabled(true))
        val track = room.localParticipant.getOrCreateDefaultAudioTrack()
        disconnectPeerConnection()
        testScheduler.advanceTimeBy(1000)
        assertNull(component.rtcEngine().publisher)

        assertFalse(room.localParticipant.setMicrophoneEnabled(true))

        completeFullReconnectRejoin()
        assertSame(track, room.localParticipant.getTrackPublication(Track.Source.MICROPHONE)?.track)
        assertTrue(track.enabled)
    }

    /**
     * The same for the camera, which a refused enable would otherwise stop: the republished track
     * would show nothing.
     */
    @Test
    fun refusedCameraEnableLeavesTheParkedTrackRunning() = runTest {
        MockCameraProvider.register()
        Shadows.shadowOf(context as Application).grantPermissions(Manifest.permission.CAMERA)
        room.setReconnectionType(ReconnectType.FORCE_FULL_RECONNECT)
        connect()
        assertTrue(room.localParticipant.setCameraEnabled(true))
        val track = room.localParticipant.getOrCreateDefaultVideoTrack()
        disconnectPeerConnection()
        testScheduler.advanceTimeBy(1000)
        assertNull(component.rtcEngine().publisher)

        assertFalse(room.localParticipant.setCameraEnabled(true))

        completeFullReconnectRejoin()
        assertSame(track, room.localParticipant.getTrackPublication(Track.Source.CAMERA)?.track)
        assertTrue(track.enabled)
    }

    /**
     * A muted publication stays parked, but the reconnect does not republish it. A refused enable
     * must therefore stop the camera it started: with nothing published, nothing could turn it off
     * again, and the camera (and its privacy indicator) would stay on.
     */
    @Test
    fun refusedCameraEnableStopsTheCameraOfAMutedParkedTrack() = runTest {
        MockCameraProvider.register()
        Shadows.shadowOf(context as Application).grantPermissions(Manifest.permission.CAMERA)
        room.setReconnectionType(ReconnectType.FORCE_FULL_RECONNECT)
        connect()
        assertTrue(room.localParticipant.setCameraEnabled(true))
        assertTrue(room.localParticipant.setCameraEnabled(false))
        val track = room.localParticipant.getOrCreateDefaultVideoTrack()
        val camera = track.capturer as MockCameraVideoCapturer
        assertFalse(camera.isCapturing)
        disconnectPeerConnection()
        testScheduler.advanceTimeBy(1000)
        assertNull(component.rtcEngine().publisher)

        assertFalse(room.localParticipant.setCameraEnabled(true))

        assertFalse("The refused enable left the camera capturing.", camera.isCapturing)
        completeFullReconnectRejoin()
        assertNull(room.localParticipant.getTrackPublication(Track.Source.CAMERA))
        assertFalse(camera.isCapturing)
        assertFalse(track.enabled)
    }

    /**
     * The same for a muted microphone: the refused enable leaves the track disabled, as its muted
     * publication had it, rather than enabled with nothing that publishes it.
     */
    @Test
    fun refusedMicrophoneEnableLeavesAMutedParkedTrackDisabled() = runTest {
        room.setReconnectionType(ReconnectType.FORCE_FULL_RECONNECT)
        connect()
        assertTrue(room.localParticipant.setMicrophoneEnabled(true))
        assertTrue(room.localParticipant.setMicrophoneEnabled(false))
        val track = room.localParticipant.getOrCreateDefaultAudioTrack()
        assertFalse(track.enabled)
        disconnectPeerConnection()
        testScheduler.advanceTimeBy(1000)
        assertNull(component.rtcEngine().publisher)

        assertFalse(room.localParticipant.setMicrophoneEnabled(true))

        assertFalse("The refused enable left the microphone track enabled.", track.enabled)
        completeFullReconnectRejoin()
        assertNull(room.localParticipant.getTrackPublication(Track.Source.MICROPHONE))
        assertFalse(track.enabled)
    }

    /**
     * libwebrtc refusing the sender (a track released underneath the publish, a publisher that
     * cannot take it) fails the publish like any other failure, instead of throwing into the app.
     */
    @Test
    fun publishWhoseSenderCannotBeAddedFails() = runTest {
        connect()
        getPublisherPeerConnection().addTransceiverError = IllegalStateException("PeerConnection has been disposed.")
        val events = EventCollector(room.localParticipant.events, coroutineRule.scope)
        val recorder = component.audioRecordPrewarmer()

        assertFalse(room.localParticipant.publishVideoTrack(createLocalTrack()))
        assertFalse(room.localParticipant.publishAudioTrack(room.localParticipant.createAudioTrack()))

        assertFalse("the failed publish left the recorder running", recorder.isRecording)
        val failures = events.stopCollecting().filterIsInstance<ParticipantEvent.LocalTrackPublicationFailed>()
        assertEquals(2, failures.count { it.e.message == "Failed to add the sender" })
    }

    /**
     * A publish takes its cid from the id the track recorded when it was created: reading a
     * track's id calls into a native object that another thread may be disposing.
     */
    @Test
    fun publishMakesNoNativeCallForItsTrackId() = runTest {
        connect()
        val rtcTrack = MockAudioStreamTrack(id = "cached_cid")
        val track = createMockLocalAudioTrack(mediaTrack = rtcTrack)
        var idCalls = 0
        rtcTrack.onId = { idCalls++ }

        assertTrue(room.localParticipant.publishAudioTrack(track))

        assertEquals(0, idCalls)
        assertTrue(wsFactory.ws.sentSignalRequests().any { it.hasAddTrack() && it.addTrack.cid == "cached_cid" })
    }

    /**
     * The resume's SyncState lists every published track by cid, including one the app disposed
     * while it was still published.
     */
    @Test
    fun publishTracksInfoNeedsNoNativeCallOnADisposedTrack() = runTest {
        connect()
        val cid = TestData.LOCAL_TRACK_PUBLISHED.trackPublished.cid
        val rtcTrack = MockAudioStreamTrack(id = cid, strictDisposal = true)
        assertTrue(room.localParticipant.publishAudioTrack(createMockLocalAudioTrack(mediaTrack = rtcTrack)))

        rtcTrack.dispose()

        assertEquals(listOf(cid), room.localParticipant.publishTracksInfo().map { it.cid })
    }

    /**
     * Unpublishing a track the app disposed underneath its publication still removes its sender,
     * and neither throws into the app nor leaves the publication behind.
     */
    @Test
    fun unpublishingATrackDisposedUnderneathItDoesNotThrow() = runTest {
        connect()
        val publisher = getPublisherPeerConnection()
        publisher.reportSenders = true
        val rtcTrack = MockAudioStreamTrack(id = "disposed_underneath", strictDisposal = true)
        val track = createMockLocalAudioTrack(mediaTrack = rtcTrack)
        assertTrue(room.localParticipant.publishAudioTrack(track))
        val removedBefore = publisher.removeTrackCount.get()

        rtcTrack.dispose()
        room.localParticipant.unpublishTrack(track)

        assertEquals(emptyMap<String, TrackPublication>(), room.localParticipant.trackPublications)
        assertEquals(removedBefore + 1, publisher.removeTrackCount.get())
    }

    @Test
    fun isMicrophoneEnabled() = runTest {
        connect()

        room.localParticipant.publishAudioTrack(
            track = createMockLocalAudioTrack(),
        )

        advanceUntilIdle()

        assertTrue(room.localParticipant.isMicrophoneEnabled)
    }

    @Test
    fun microphoneEnabledFlow() = runTest {
        connect()

        val signal = MutableStateFlow<Unit?>(null)
        val job = async {
            room.localParticipant::isMicrophoneEnabled.flow
                .toListUntilSignal(signal)
        }
        room.localParticipant.publishAudioTrack(
            track = createMockLocalAudioTrack(),
        )

        room.localParticipant.setMicrophoneEnabled(false)
        signal.compareAndSet(null, Unit)
        val collectedList = job.await()
        assertEquals(3, collectedList.size)
        assertFalse(collectedList[0])
        assertTrue(collectedList[1])
        assertFalse(collectedList[2])
    }

    @Test
    fun publishData() = runTest {
        connect()
        val pubPeerConnection = getPublisherPeerConnection()
        val pubDataChannel = pubPeerConnection.dataChannels[RTCEngine.RELIABLE_DATA_CHANNEL_LABEL] as MockDataChannel

        val data = "hello".toByteArray()
        assertTrue(room.localParticipant.publishData(data).isSuccess)

        assertEquals(1, pubDataChannel.sentBuffers.size)

        val headerPacket = DataPacket.parseFrom(ByteString.copyFrom(pubDataChannel.sentBuffers[0].data))
        assertEquals(1, headerPacket.sequence)
        assertTrue(headerPacket.hasUser())

        assertTrue(headerPacket.user.payload.toByteArray().contentEquals(data))
    }

    @Test
    fun publishDataReturnsFailureWhenPublisherChannelIsMissing() = runTest {
        connect()

        val rtcEngine = component.rtcEngine()
        val reliableDataChannelField = RTCEngine::class.java.getDeclaredField("reliableDataChannel")
        reliableDataChannelField.isAccessible = true
        reliableDataChannelField.set(rtcEngine, null)

        val result = room.localParticipant.publishData("hello".toByteArray())

        assertTrue(result.isFailure)
        assertTrue(result.exceptionOrNull() is RoomException.ConnectException)
    }

    @Test
    fun publishDataReturnsFailureWhenDataChannelSendFails() = runTest {
        connect()
        val pubPeerConnection = getPublisherPeerConnection()
        val pubDataChannel = pubPeerConnection.dataChannels[RTCEngine.RELIABLE_DATA_CHANNEL_LABEL] as MockDataChannel
        pubDataChannel.sendResult = false

        val result = room.localParticipant.publishData("hello".toByteArray())

        assertTrue(result.isFailure)
        assertTrue(result.exceptionOrNull() is RoomException.ConnectException)

        pubDataChannel.sendResult = true
        val retryResult = room.localParticipant.publishData("hello".toByteArray())

        assertTrue(retryResult.isSuccess)
        assertEquals(2, pubDataChannel.sentBuffers.size)

        val retriedPacket = DataPacket.parseFrom(ByteString.copyFrom(pubDataChannel.sentBuffers[1].data))
        assertEquals(1, retriedPacket.sequence)
    }
}
