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
import android.content.Context
import android.content.Intent
import androidx.annotation.CheckResult
import androidx.annotation.VisibleForTesting
import com.google.protobuf.ByteString
import dagger.assisted.Assisted
import dagger.assisted.AssistedFactory
import dagger.assisted.AssistedInject
import io.livekit.android.ConnectOptions
import io.livekit.android.audio.AudioRecorderGate
import io.livekit.android.audio.ScreenAudioCapturer
import io.livekit.android.coroutines.reportContainedFailure
import io.livekit.android.dagger.CapabilitiesGetter
import io.livekit.android.dagger.InjectionNames
import io.livekit.android.events.ParticipantEvent
import io.livekit.android.room.ClientProtocolVersion
import io.livekit.android.room.ConnectionState
import io.livekit.android.room.DefaultsManager
import io.livekit.android.room.RTCEngine
import io.livekit.android.room.Room
import io.livekit.android.room.SenderTransceiverHandle
import io.livekit.android.room.TrackBitrateInfo
import io.livekit.android.room.datastream.outgoing.OutgoingDataStreamManager
import io.livekit.android.room.isSVCCodec
import io.livekit.android.room.rpc.RpcClientManager
import io.livekit.android.room.rpc.RpcManager
import io.livekit.android.room.rpc.RpcServerManager
import io.livekit.android.room.track.DataPublishReliability
import io.livekit.android.room.track.LocalAudioTrack
import io.livekit.android.room.track.LocalAudioTrackOptions
import io.livekit.android.room.track.LocalScreencastVideoTrack
import io.livekit.android.room.track.LocalTrackPublication
import io.livekit.android.room.track.LocalVideoTrack
import io.livekit.android.room.track.LocalVideoTrackOptions
import io.livekit.android.room.track.MicrophoneFailure
import io.livekit.android.room.track.Track
import io.livekit.android.room.track.TrackException
import io.livekit.android.room.track.TrackPublication
import io.livekit.android.room.track.VideoCaptureParameter
import io.livekit.android.room.track.VideoCodec
import io.livekit.android.room.track.VideoEncoding
import io.livekit.android.room.track.VideoPreset
import io.livekit.android.room.track.screencapture.ScreenCaptureParams
import io.livekit.android.room.util.EncodingUtils
import io.livekit.android.rpc.RpcError
import io.livekit.android.util.LKLog
import io.livekit.android.util.flow
import io.livekit.android.util.rethrowIfCancellationSignal
import io.livekit.android.webrtc.sortVideoCodecPreferences
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import livekit.LivekitModels
import livekit.LivekitModels.AudioTrackFeature
import livekit.LivekitModels.Codec
import livekit.LivekitModels.DataPacket
import livekit.LivekitModels.TrackInfo
import livekit.LivekitRtc
import livekit.LivekitRtc.AddTrackRequest
import livekit.LivekitRtc.SimulcastCodec
import livekit.org.webrtc.EglBase
import livekit.org.webrtc.PeerConnectionFactory
import livekit.org.webrtc.RtpParameters
import livekit.org.webrtc.RtpTransceiver
import livekit.org.webrtc.RtpTransceiver.RtpTransceiverInit
import livekit.org.webrtc.SurfaceTextureHelper
import livekit.org.webrtc.VideoCapturer
import livekit.org.webrtc.VideoProcessor
import java.util.Collections
import java.util.concurrent.atomic.AtomicBoolean
import javax.inject.Named
import kotlin.coroutines.ContinuationInterceptor
import kotlin.coroutines.coroutineContext
import kotlin.math.max
import kotlin.math.min
import kotlin.time.Duration

class LocalParticipant
@AssistedInject
internal constructor(
    @Assisted
    internal var dynacast: Boolean,
    internal val engine: RTCEngine,
    private val peerConnectionFactory: PeerConnectionFactory,
    private val context: Context,
    private val eglBase: EglBase,
    private val screencastVideoTrackFactory: LocalScreencastVideoTrack.Factory,
    private val videoTrackFactory: LocalVideoTrack.Factory,
    private val audioTrackFactory: LocalAudioTrack.Factory,
    private val defaultsManager: DefaultsManager,
    @Named(InjectionNames.DISPATCHER_DEFAULT)
    coroutineDispatcher: CoroutineDispatcher,
    @Named(InjectionNames.SENDER)
    private val capabilitiesGetter: CapabilitiesGetter,
    private val outgoingDataStreamManager: OutgoingDataStreamManager,
    private val rpcClientManager: RpcClientManager,
    private val rpcServerManager: RpcServerManager,
) : Participant(Sid(""), null, coroutineDispatcher),
    OutgoingDataStreamManager by outgoingDataStreamManager,
    RpcManager {

    var audioTrackCaptureDefaults: LocalAudioTrackOptions by defaultsManager::audioTrackCaptureDefaults
    var audioTrackPublishDefaults: AudioTrackPublishDefaults by defaultsManager::audioTrackPublishDefaults
    var videoTrackCaptureDefaults: LocalVideoTrackOptions by defaultsManager::videoTrackCaptureDefaults
    var videoTrackPublishDefaults: VideoTrackPublishDefaults by defaultsManager::videoTrackPublishDefaults
    var screenShareTrackCaptureDefaults: LocalVideoTrackOptions by defaultsManager::screenShareTrackCaptureDefaults
    var screenShareTrackPublishDefaults: VideoTrackPublishDefaults by defaultsManager::screenShareTrackPublishDefaults

    /**
     * Publications parked for the next reconnect or room switch to republish. Guarded by
     * [republishLock].
     */
    private var republishes: List<LocalTrackPublication>? = null

    /** Guards [republishes] and [republishGeneration]. No other lock is taken while it is held. */
    private val republishLock = Any()

    /**
     * Bumped whenever a cleanup releases or drops the parked publications, so that a republish
     * still unwinding from before it cannot park them again. Guarded by [republishLock].
     */
    private var republishGeneration = 0

    private val localTrackPublications
        get() = trackPublications.values
            .mapNotNull { it as? LocalTrackPublication }
            .toList()

    private val jobs = mutableMapOf<LocalTrackPublication, Job>()

    // For ensuring that only one caller can execute setTrackEnabled at a time.
    // Without it, there's a potential to create multiple of the same source,
    // Camera has deadlock issues with multiple CameraCapturers trying to activate/stop.
    private val sourcePubLocks = Track.Source.entries.associateWith { Mutex() }

    internal val enabledPublishVideoCodecs = Collections.synchronizedList(mutableListOf<Codec>())

    internal var defaultAudioTrack: LocalAudioTrack? = null
    internal var defaultVideoTrack: LocalVideoTrack? = null

    /**
     * When true, [cleanup] unpublishes tracks but keeps them (and their capturers)
     * alive so they can be republished on the next connection. See
     * [Room.keepLocalMediaOnDisconnect].
     */
    internal var retainLocalMediaOnCleanup: Boolean = false

    internal fun reinitialize(connectOptions: ConnectOptions) {
        reinitialize()
        clientProtocol = connectOptions.clientProtocol.value
    }

    /**
     * Returns the default audio track, or creates one if it doesn't exist.
     * @exception SecurityException will be thrown if [Manifest.permission.RECORD_AUDIO] permission is missing.
     */
    @Synchronized
    fun getOrCreateDefaultAudioTrack(): LocalAudioTrack {
        return defaultAudioTrack ?: createAudioTrack().also {
            defaultAudioTrack = it
        }
    }

    /**
     * Returns the default video track, or creates one if it doesn't exist.
     * @exception SecurityException will be thrown if [Manifest.permission.CAMERA] permission is missing.
     */
    @Synchronized
    fun getOrCreateDefaultVideoTrack(): LocalVideoTrack {
        return defaultVideoTrack ?: createVideoTrack().also {
            defaultVideoTrack = it
        }
    }

    /**
     * Creates an audio track, recording audio through the microphone with the given [options].
     *
     * @param name The name of the track.
     * @param options The capture options to use for this track, or [Room.audioTrackCaptureDefaults] if none is passed.
     * @exception SecurityException will be thrown if [Manifest.permission.RECORD_AUDIO] permission is missing.
     */
    fun createAudioTrack(
        name: String = "",
        options: LocalAudioTrackOptions = audioTrackCaptureDefaults,
    ): LocalAudioTrack {
        return LocalAudioTrack.createTrack(context, peerConnectionFactory, options, audioTrackFactory, name)
    }

    /**
     * Creates a video track, recording video through the supplied [capturer].
     *
     * This method will call [VideoCapturer.initialize] and handle the lifecycle of
     * [SurfaceTextureHelper].
     *
     * @param name The name of the track.
     * @param capturer The capturer to use for this track.
     * @param options The capture options to use for this track, or [Room.videoTrackCaptureDefaults] if none is passed.
     * @param videoProcessor A video processor to attach to this track that can modify the frames before publishing.
     */
    fun createVideoTrack(
        name: String = "",
        capturer: VideoCapturer,
        options: LocalVideoTrackOptions = videoTrackCaptureDefaults.copy(),
        videoProcessor: VideoProcessor? = null,
    ): LocalVideoTrack {
        return LocalVideoTrack.createTrack(
            peerConnectionFactory = peerConnectionFactory,
            context = context,
            name = name,
            capturer = capturer,
            options = options,
            rootEglBase = eglBase,
            trackFactory = videoTrackFactory,
            videoProcessor = videoProcessor,
        )
    }

    /**
     * Creates a video track, recording video through the camera with the given [options].
     *
     * Note: If using this in conjunction with [setCameraEnabled], ensure that your created
     * camera track is published first before using [setCameraEnabled]. Otherwise, the LiveKit
     * SDK will attempt to create its own camera track to manage, and will cause issues since
     * generally only one camera session can be active at a time.
     *
     * @param name The name of the track
     * @param options The capture options to use for this track, or [Room.videoTrackCaptureDefaults] if none is passed.
     * @param videoProcessor A video processor to attach to this track that can modify the frames before publishing.
     * @exception SecurityException will be thrown if [Manifest.permission.CAMERA] permission is missing.
     */
    fun createVideoTrack(
        name: String = "",
        options: LocalVideoTrackOptions = videoTrackCaptureDefaults.copy(),
        videoProcessor: VideoProcessor? = null,
    ): LocalVideoTrack {
        return LocalVideoTrack.createCameraTrack(
            peerConnectionFactory,
            context,
            name,
            options,
            eglBase,
            videoTrackFactory,
            videoProcessor = videoProcessor,
        )
    }

    /**
     * Creates a screencast video track.
     *
     * @param name The name of the track.
     * @param mediaProjectionPermissionResultData The resultData returned from launching
     * [MediaProjectionManager.createScreenCaptureIntent()](https://developer.android.com/reference/android/media/projection/MediaProjectionManager#createScreenCaptureIntent()).
     * @param options The capture options to use for this track, or [Room.screenShareTrackCaptureDefaults] if none is passed.
     * @param videoProcessor A video processor to attach to this track that can modify the frames before publishing.
     */
    fun createScreencastTrack(
        name: String = "",
        mediaProjectionPermissionResultData: Intent,
        options: LocalVideoTrackOptions = screenShareTrackCaptureDefaults.copy(),
        videoProcessor: VideoProcessor? = null,
        onStop: (Track) -> Unit,
    ): LocalScreencastVideoTrack {
        val screencastOptions = options.copy(isScreencast = true)
        return LocalScreencastVideoTrack.createTrack(
            mediaProjectionPermissionResultData,
            peerConnectionFactory,
            context,
            name,
            screencastOptions,
            eglBase,
            screencastVideoTrackFactory,
            videoProcessor,
            onStop,
        )
    }

    override fun getTrackPublication(source: Track.Source): LocalTrackPublication? {
        return super.getTrackPublication(source) as? LocalTrackPublication
    }

    override fun getTrackPublicationByName(name: String): LocalTrackPublication? {
        return super.getTrackPublicationByName(name) as? LocalTrackPublication
    }

    /**
     * If set to enabled, creates and publishes a camera video track if not already done, and starts the camera.
     *
     * If set to disabled, mutes and stops the camera.
     *
     * This will use capture and publish default options from [Room].
     *
     * @see Room.videoTrackCaptureDefaults
     * @see Room.videoTrackPublishDefaults
     * @return true if the change was successful, or false if it failed.
     */
    @Throws(TrackException.PublishException::class)
    suspend fun setCameraEnabled(enabled: Boolean): Boolean {
        return setCaptureEnabled(Track.Source.CAMERA, enabled)
    }

    /**
     * If set to enabled, creates and publishes a microphone audio track if not already done, and unmutes the mic.
     *
     * If set to disabled, mutes the mic.
     *
     * This will use capture and publish default options from [Room].
     *
     * @see Room.audioTrackCaptureDefaults
     * @see Room.audioTrackPublishDefaults
     * @return true if the change was successful, or false if it failed.
     */
    @Throws(TrackException.PublishException::class)
    suspend fun setMicrophoneEnabled(enabled: Boolean): Boolean {
        return setCaptureEnabled(Track.Source.MICROPHONE, enabled)
    }

    /**
     * If set to enabled, creates and publishes a screenshare video track.
     *
     * If set to disabled, unpublishes the screenshare video track.
     *
     * This will use capture and publish default options from [Room].
     *
     * For screenshare audio, a [ScreenAudioCapturer] can be used.
     *
     * If a screen capture track is created but enabling fails or is cancelled, the capture is
     * stopped and released, and [ScreenCaptureParams.onStop] is invoked.
     *
     * @param screenCaptureParams When enabling the screenshare, this must be provided with
     * [ScreenCaptureParams.mediaProjectionPermissionResultData] containing resultData returned from launching
     * [MediaProjectionManager.createScreenCaptureIntent()](https://developer.android.com/reference/android/media/projection/MediaProjectionManager#createScreenCaptureIntent()).
     * @throws IllegalArgumentException if attempting to enable screenshare without [screenCaptureParams]
     * @see Room.screenShareTrackCaptureDefaults
     * @see Room.screenShareTrackPublishDefaults
     * @see ScreenAudioCapturer
     * @return true if the change was successful, or false if it failed.
     */
    @Throws(TrackException.PublishException::class)
    suspend fun setScreenShareEnabled(
        enabled: Boolean,
        screenCaptureParams: ScreenCaptureParams? = null,
    ): Boolean {
        return setTrackEnabled(Track.Source.SCREEN_SHARE, enabled, screenCaptureParams)
    }

    private fun isTrackPublished(track: Track): Boolean {
        return localTrackPublications.any { it.track == track }
    }

    /**
     * Whether [track] belongs to a publication parked for the next reconnect or room switch, which
     * republishes it as it is. A muted one does not count: the republish drops it (see
     * [republishTrack]), so nothing would publish or stop its track afterwards.
     */
    private fun isParkedForRepublish(track: Track): Boolean {
        return synchronized(republishLock) {
            republishes.orEmpty().any { it.track === track && !it.muted }
        }
    }

    /**
     * Enabling and muting the camera or microphone block on the RTC thread and on the platform
     * recorder, for seconds in the worst case, and apps call this from the main thread. So it
     * runs on this participant's dispatcher instead of the caller's.
     */
    private suspend fun setCaptureEnabled(source: Track.Source, enabled: Boolean): Boolean {
        val dispatcher = scope.coroutineContext[ContinuationInterceptor]
            ?: return setTrackEnabled(source, enabled)
        return withContext(dispatcher) {
            setTrackEnabled(source, enabled)
        }
    }

    private suspend fun setTrackEnabled(
        source: Track.Source,
        enabled: Boolean,
        screenCaptureParams: ScreenCaptureParams? = null,
    ): Boolean {
        var success = false
        val pubLock = sourcePubLocks[source]!!
        pubLock.withLock {
            val pub = getTrackPublication(source)
            if (enabled) {
                if (pub != null) {
                    // Publication exists, just unmute the existing track.
                    pub.muted = false
                    if (source == Track.Source.CAMERA && pub.track is LocalVideoTrack) {
                        (pub.track as? LocalVideoTrack)?.startCapture()
                    }
                    // An audio track stays muted when the microphone cannot be opened.
                    success = !pub.muted
                } else {
                    // Not published yet, create the default track and publish.
                    when (source) {
                        Track.Source.CAMERA -> {
                            val track = getOrCreateDefaultVideoTrack()
                            try {
                                track.start()
                                track.startCapture()
                                // A concurrent publish outside the pub lock may already own this
                                // shared track, in which case it is live and the enable succeeded.
                                success = publishVideoTrack(track) || isTrackPublished(track)
                            } finally {
                                // Cancellation unwinds without assigning success, so ownership is
                                // rechecked here before tearing the track down. Retained media
                                // stays as it was: it is the app's to stop, and a skip landing in
                                // the middle of a connect must not blank the self-view. So does a
                                // track the next reconnect or switch republishes as it is.
                                val keepsRunning = retainLocalMediaOnCleanup || isParkedForRepublish(track)
                                if (!success && !isTrackPublished(track) && !keepsRunning) {
                                    track.stopCapture()
                                    track.stop()
                                }
                            }
                        }

                        Track.Source.MICROPHONE -> {
                            val track = getOrCreateDefaultAudioTrack()
                            try {
                                track.prewarm()
                                track.start()
                                // A concurrent publish outside the pub lock may already own this
                                // shared track, in which case it is live and the enable succeeded.
                                success = publishAudioTrack(track) || isTrackPublished(track)
                            } finally {
                                // Cancellation unwinds without assigning success, so ownership is
                                // rechecked here before tearing the track down. A track the next
                                // reconnect or switch republishes as it is stays enabled; its
                                // republish starts the recorder again.
                                if (!success && !isTrackPublished(track)) {
                                    if (!isParkedForRepublish(track)) {
                                        track.stop()
                                    }
                                    track.stopPrewarm()
                                }
                            }
                        }

                        Track.Source.SCREEN_SHARE -> {
                            if (screenCaptureParams == null) {
                                throw IllegalArgumentException("Media Projection params is required to create a screen share track.")
                            }
                            // MediaProjection termination and setup failure may race, but onStop
                            // is a single terminal signal for each enable attempt.
                            val stopNotified = AtomicBoolean(false)
                            fun notifyStopped() {
                                if (stopNotified.compareAndSet(false, true)) {
                                    screenCaptureParams.onStop?.invoke()
                                }
                            }

                            val track =
                                createScreencastTrack(mediaProjectionPermissionResultData = screenCaptureParams.mediaProjectionPermissionResultData) {
                                    unpublishTrack(it)
                                    notifyStopped()
                                }
                            try {
                                track.startForegroundService(screenCaptureParams.notificationId, screenCaptureParams.notification)
                                track.startCapture()
                                success = publishVideoTrack(track, options = VideoTrackPublishOptions(null, screenShareTrackPublishDefaults))
                            } finally {
                                if (!success) {
                                    // stop() releases the screen capture service binding as well.
                                    track.stopCapture()
                                    track.stop()
                                    track.dispose()
                                    notifyStopped()
                                }
                            }
                        }

                        else -> {
                            LKLog.w { "Attempting to enable an unknown source, ignoring." }
                        }
                    }
                }
            } else {
                pub?.track?.let { track ->
                    // screenshare cannot be muted, unpublish instead
                    if (pub.source == Track.Source.SCREEN_SHARE) {
                        unpublishTrack(track)
                    } else {
                        pub.muted = true

                        // Release camera session so other apps can use.
                        if (pub.source == Track.Source.CAMERA && track is LocalVideoTrack) {
                            track.stopCapture()
                        }
                    }
                }
                success = true
            }
            return@withLock
        }

        return success
    }

    /**
     * Publishes an audio track.
     *
     * @param track The track to publish.
     * @param options The publish options to use, or [Room.audioTrackPublishDefaults] if none is passed.
     * @return true if the track published successfully
     */
    suspend fun publishAudioTrack(
        track: LocalAudioTrack,
        options: AudioTrackPublishOptions = AudioTrackPublishOptions(
            null,
            audioTrackPublishDefaults,
        ).copy(preconnect = defaultsManager.isPrerecording),
        publishListener: PublishListener? = null,
    ): Boolean {
        if (track.isDisposed) {
            LKLog.w { "Attempting to publish a disposed track, ignoring." }
            return false
        }

        fun refuse(failure: TrackException.PublishException): Boolean {
            publishListener?.onPublishFailure(failure)
            eventBus.postEvent(ParticipantEvent.LocalTrackPublicationFailed(this, track, failure), scope)
            return false
        }

        // A cancelled publish ends as a cancellation. One that cannot happen must not start the
        // recorder, which nothing would hold afterwards.
        currentCoroutineContext().ensureActive()
        if (!engine.isPublishable) {
            return refuse(TrackException.PublishException("Not connected!"))
        }

        // Publishing makes libwebrtc start recording once the offer is answered. The recorder
        // has to be running by then, see AudioRecorderGate.
        val hold = track.recorderGate.acquire(track, track.options).getOrElse { e ->
            return refuse(
                e as? TrackException.MicrophoneUnavailableException
                    ?: TrackException.MicrophoneUnavailableException(MicrophoneFailure.RECORDER_UNAVAILABLE),
            )
        }

        val encodings = listOf(
            RtpParameters.Encoding(null, true, null).apply {
                if (options.audioBitrate != null && options.audioBitrate > 0) {
                    maxBitrateBps = options.audioBitrate
                }
            },
        )
        var publication: LocalTrackPublication? = null
        try {
            // Starting the recorder can take hundreds of milliseconds. A teardown that began
            // meanwhile owns the session, and a transport that closed meanwhile may have stopped
            // the recorder again.
            currentCoroutineContext().ensureActive()
            if (!hold.isCurrent || !engine.isPublishable) {
                return refuse(TrackException.PublishException("Not connected!"))
            }
            publication = publishTrackImpl(
                track = track,
                options = options,
                requestConfig = {
                    disableDtx = !options.dtx
                    disableRed = !options.red
                    addAllAudioFeatures(options.getFeaturesList())
                    source = options.source?.toProto() ?: LivekitModels.TrackSource.MICROPHONE
                },
                encodings = encodings,
                publishListener = publishListener,
                recorderHold = hold,
            )
        } catch (e: TrackException.PublishException) {
            LKLog.e(e) { "Error thrown when publishing track:" }
        } finally {
            // Also reached on cancellation. Gives back only this publish's hold, so a concurrent
            // publish of the same track keeps its own. Once the track is published, its
            // publication carries the hold, even if the publish failed after that.
            if (track.carriedRecorderHold !== hold) {
                hold.abandon()
            }
        }

        if (publication != null) {
            val job = scope.launch {
                track::features.flow.collect {
                    engine.updateLocalAudioTrack(publication.sid, it + options.getFeaturesList())
                }
            }
            jobs[publication] = job
        }

        return publication != null
    }

    /**
     * Publishes an video track.
     *
     * @param track The track to publish.
     * @param options The publish options to use, or [Room.videoTrackPublishDefaults] if none is passed.
     * @return true if the track published successfully
     */
    suspend fun publishVideoTrack(
        track: LocalVideoTrack,
        options: VideoTrackPublishOptions = VideoTrackPublishOptions(
            null,
            if (track.options.isScreencast) screenShareTrackPublishDefaults else videoTrackPublishDefaults,
        ),
        publishListener: PublishListener? = null,
    ): Boolean {
        @Suppress("NAME_SHADOWING") var options = options

        if (track.isDisposed) {
            LKLog.w { "Attempting to publish a disposed track, ignoring." }
            return false
        }

        val rtcTrackId = track.withRTCTrack(null) { id() }
        if (rtcTrackId == null) {
            LKLog.w { "Attempting to publish a disposed track, ignoring." }
            return false
        }

        synchronized(enabledPublishVideoCodecs) {
            if (enabledPublishVideoCodecs.isNotEmpty()) {
                if (enabledPublishVideoCodecs.none { allowedCodec -> allowedCodec.mime.mimeTypeToVideoCodec().equals(options.videoCodec, ignoreCase = true) }) {
                    val oldCodec = options.videoCodec
                    val newCodec = enabledPublishVideoCodecs
                        .firstOrNull { it.mime.mimeTypeToVideoCodec() != null }
                        ?.mime?.mimeTypeToVideoCodec()

                    if (newCodec != null) {
                        LKLog.w { "$oldCodec not enabled on server, falling back to supported codec $newCodec" }
                        options = options.copy(videoCodec = newCodec)
                    }
                }
            }
        }

        val isSVC = isSVCCodec(options.videoCodec)

        if (isSVC) {
            dynacast = true

            // Ensure backup codec and scalability for svc codecs.
            if (options.backupCodec == null) {
                options = options.copy(backupCodec = BackupVideoCodec())
            }
            if (options.scalabilityMode == null) {
                options = options.copy(scalabilityMode = "L3T3_KEY")
            }
            // VP9/AV1 with screen sharing requires single spatial layer, always override
            if (track.options.isScreencast) {
                options = options.copy(scalabilityMode = "L1T3")
            }
        }
        val encodings = computeVideoEncodings(track.options.isScreencast, track.dimensions, options)
        val videoLayers =
            EncodingUtils.videoLayersFromEncodings(track.dimensions.width, track.dimensions.height, encodings, isSVC)

        var publication: LocalTrackPublication? = null
        try {
            publication = publishTrackImpl(
                track = track,
                options = options,
                requestConfig = {
                    width = track.dimensions.width
                    height = track.dimensions.height
                    source = resolveVideoTrackSource(track, options).toProto()
                    addAllLayers(videoLayers)

                    addSimulcastCodecs(
                        with(SimulcastCodec.newBuilder()) {
                            codec = options.videoCodec
                            cid = rtcTrackId
                            build()
                        },
                    )
                    // set up backup codec
                    if (options.backupCodec?.codec != null && options.videoCodec != options.backupCodec?.codec) {
                        addSimulcastCodecs(
                            with(SimulcastCodec.newBuilder()) {
                                codec = options.backupCodec!!.codec
                                cid = ""
                                build()
                            },
                        )
                    }
                },
                encodings = encodings,
                publishListener = publishListener,
            )
        } catch (e: TrackException.PublishException) {
            LKLog.e(e) { "Error thrown when publishing track:" }
        }

        return publication != null
    }

    private fun hasPermissionsToPublish(source: Track.Source): Boolean {
        val permissions = this.permissions
        if (permissions == null) {
            LKLog.w { "No permissions present for publishing track." }
            return false
        }
        val canPublish = permissions.canPublish
        val canPublishSources = permissions.canPublishSources

        val sourceAllowed = canPublishSources.contains(source)

        if (canPublish && (canPublishSources.isEmpty() || sourceAllowed)) {
            return true
        }

        LKLog.w { "insufficient permissions to publish" }
        return false
    }

    /**
     * @param recorderHold the recorder hold of an audio publish. Its publication carries it.
     * @throws TrackException.PublishException thrown when the publish fails. see [TrackException.PublishException.message] for details.
     * @return true if the track publish was successful.
     */
    @Suppress("LongParameterList")
    @Throws(TrackException.PublishException::class)
    private suspend fun publishTrackImpl(
        track: Track,
        options: TrackPublishOptions,
        requestConfig: AddTrackRequest.Builder.() -> Unit,
        encodings: List<RtpParameters.Encoding> = emptyList(),
        publishListener: PublishListener? = null,
        recorderHold: AudioRecorderGate.Hold? = null,
    ): LocalTrackPublication? {
        // A publish cancelled by a teardown (the reconnect or switch job it runs in) must end as a
        // cancellation, never as a reported failure: callers such as republishTracks park on it.
        currentCoroutineContext().ensureActive()
        if (track.isDisposed) {
            LKLog.w { "Attempting to publish a disposed track, ignoring." }
            return null
        }

        fun onPublishFailure(e: TrackException.PublishException, triggerEvent: Boolean = true) {
            publishListener?.onPublishFailure(e)
            if (triggerEvent) {
                eventBus.postEvent(ParticipantEvent.LocalTrackPublicationFailed(this, track, e), scope)
            }
        }

        val addTrackRequestBuilder = AddTrackRequest.newBuilder().apply {
            this.requestConfig()
        }

        val trackSource = Track.Source.fromProto(addTrackRequestBuilder.source ?: LivekitModels.TrackSource.UNRECOGNIZED)
        if (!hasPermissionsToPublish(trackSource)) {
            val exception = TrackException.PublishException("Failed to publish track, insufficient permissions")
            onPublishFailure(exception)
            throw exception
        }

        @Suppress("NAME_SHADOWING") var options = options

        @Suppress("NAME_SHADOWING") var encodings = encodings

        if (isTrackPublished(track)) {
            LKLog.w { "Track has already been published, not publishing again." }
            onPublishFailure(TrackException.PublishException("Track has already been published"), triggerEvent = false)
            return null
        }

        // connectionState alone lags: close() sets it last, after it disposed the publisher.
        if (engine.connectionState == ConnectionState.DISCONNECTED || !engine.isPublishable) {
            onPublishFailure(TrackException.PublishException("Not connected!"))
            return null
        }

        if (track is LocalVideoTrack) {
            track.clearSimulcastCodecs()
        }

        // The id recorded with the track: reading rtcTrack's own id would call into a native track
        // that another thread may be disposing.
        val cid = track.rtcTrackId ?: run {
            onPublishFailure(TrackException.PublishException("Failed to get track id"))
            return null
        }

        // libwebrtc refuses a sender, or its configuration, with an unchecked exception, for example
        // for a track or a peer connection released underneath this publish. That is a failed
        // publish like any other, not an exception for the app.
        fun senderFailure(e: Exception): TrackException.PublishException {
            val exception = TrackException.PublishException("Failed to add the sender", e)
            onPublishFailure(exception)
            return exception
        }

        fun configureSender(transceiver: RtpTransceiver) {
            track.statsGetter = engine.createStatsGetter(transceiver.sender)

            val finalOptions = options
            // Handle trackBitrates - apply start bitrate for all video codecs to prevent initial blurriness.
            // - SVC codecs: use first encoding's bitrate (single stream with built-in layers)
            // - Simulcast: sum all encoding bitrates (independent streams, BWE needs total)
            if (encodings.isNotEmpty() && finalOptions is VideoTrackPublishOptions) {
                val targetBitrateBps: Long = if (isSVCCodec(finalOptions.videoCodec)) {
                    (encodings.firstOrNull()?.maxBitrateBps ?: 0).toLong()
                } else {
                    encodings.sumOf { (it.maxBitrateBps ?: 0).toLong() }
                }
                if (targetBitrateBps > 0) {
                    engine.registerTrackBitrateInfo(
                        cid = cid,
                        TrackBitrateInfo(
                            codec = finalOptions.videoCodec,
                            targetBitrateKbps = targetBitrateBps / 1000,
                            isScreenShare = trackSource == Track.Source.SCREEN_SHARE,
                        ),
                    )
                }
            }

            if (finalOptions is VideoTrackPublishOptions) {
                // Set preferred video codec order
                transceiver.sortVideoCodecPreferences(finalOptions.videoCodec, capabilitiesGetter)
                (track as LocalVideoTrack).codec = finalOptions.videoCodec

                transceiver.applyDegradationPreference(finalOptions.degradationPreference, trackSource)
            }
        }

        // For fast publish, we can negotiate PC and request add track at the same time
        var senderTransceiver: SenderTransceiverHandle? = null
        var previousTrackTransceiver: RtpTransceiver? = null
        suspend fun negotiate() {
            currentCoroutineContext().ensureActive()
            // The session closed since the checks above, while this publish was blocked.
            if (this.engine.publisher == null) {
                val exception = TrackException.PublishException("publisher is not configured yet!")
                onPublishFailure(exception)
                throw exception
            }
            // On the legacy path the server answers first, and the transport may have closed
            // meanwhile, stopping the recorder this publish started.
            if (recorderHold?.isCurrent == false) {
                val exception = TrackException.PublishException(STALE_RECORDER_HOLD_MESSAGE)
                onPublishFailure(exception)
                throw exception
            }

            val transInit = RtpTransceiverInit(
                RtpTransceiver.RtpTransceiverDirection.SEND_ONLY,
                listOf(this.sid.value),
                encodings,
            )
            val createdTransceiver = try {
                // Ownership must be recorded before cancellation can discard the RTC-thread result.
                withContext(NonCancellable) {
                    engine.createSenderTransceiver(track.rtcTrack, transInit).also {
                        senderTransceiver = it
                    }
                }
            } catch (e: Exception) {
                e.rethrowIfCancellationSignal()
                throw senderFailure(e)
            }
            coroutineContext.ensureActive()
            val transceiver = createdTransceiver?.transceiver

            if (transceiver == null) {
                val exception = TrackException.PublishException("null sender returned from peer connection")
                onPublishFailure(exception)
                throw exception
            }

            when (track) {
                is LocalVideoTrack -> {
                    previousTrackTransceiver = track.transceiver
                    track.transceiver = transceiver
                }

                is LocalAudioTrack -> {
                    previousTrackTransceiver = track.transceiver
                    track.transceiver = transceiver
                }

                else -> {
                    throw IllegalArgumentException("Trying to publish a non local track of type ${track.javaClass}")
                }
            }

            try {
                configureSender(transceiver)
            } catch (e: Exception) {
                e.rethrowIfCancellationSignal()
                throw senderFailure(e)
            }

            // PublisherTransportObserver.onRenegotiationNeeded() gets triggered automatically
            // so no need to call negotiate manually.
        }

        suspend fun requestAddTrack(): TrackInfo? {
            return try {
                engine.addTrack(
                    cid = cid,
                    name = options.name ?: track.name,
                    kind = track.kind.toProto(),
                    stream = options.stream,
                    builder = addTrackRequestBuilder,
                )
            } catch (e: Exception) {
                onPublishFailure(TrackException.PublishException("Failed to publish track", e))
                e.rethrowIfCancellationSignal()
                null
            }
        }

        if (recorderHold?.isCurrent == false) {
            onPublishFailure(TrackException.PublishException(STALE_RECORDER_HOLD_MESSAGE))
            return null
        }

        var publication: LocalTrackPublication? = null
        try {
            val trackInfo: TrackInfo?
            if (enabledPublishVideoCodecs.isNotEmpty()) {
                // Can simultaneous publish and negotiate.
                // codec is pre-verified in publishVideoTrack
                trackInfo = coroutineScope {
                    // addTrack installs its waiter and sends the request before its first suspension.
                    val publishJob = async(start = CoroutineStart.UNDISPATCHED) { requestAddTrack() }
                    negotiate()
                    return@coroutineScope publishJob.await()
                }
            } else {
                // legacy path.
                trackInfo = requestAddTrack()
                if (trackInfo != null) {
                    if (options is VideoTrackPublishOptions) {
                        // server might not support the codec the client has requested, in that case, fallback
                        // to a supported codec
                        val primaryCodecMime = trackInfo.codecsList.firstOrNull()?.mimeType

                        if (primaryCodecMime != null) {
                            val updatedCodec = primaryCodecMime.mimeTypeToVideoCodec()
                            if (updatedCodec != null && updatedCodec != options.videoCodec) {
                                LKLog.d { "falling back to server selected codec: $updatedCodec" }
                                options = options.copy(videoCodec = updatedCodec)

                                // recompute encodings since bitrates/etc could have changed
                                val videoTrack = track as LocalVideoTrack

                                encodings = computeVideoEncodings(videoTrack.options.isScreencast, videoTrack.dimensions, options)
                                encodings // encodings is used in negotiate, this suppresses unused lint
                            }
                        }
                    }

                    negotiate()
                }
            }

            if (trackInfo != null) {
                publication = LocalTrackPublication(
                    info = trackInfo,
                    track = track,
                    participant = this,
                    options = options,
                )
                // In the track's slot before the publication can be found: an unpublish that finds
                // it, on any thread, takes this hold along with it.
                val replacedHold = if (track is LocalAudioTrack && recorderHold != null) track.replaceRecorderHold(recorderHold) else null
                addTrackPublication(publication)
                replacedHold?.takeIf { it !== recorderHold }?.release()
                LKLog.v { "add track publication $publication" }

                publishListener?.onPublishSuccess(publication)
                internalListener?.onTrackPublished(publication, this)
                eventBus.postEvent(ParticipantEvent.LocalTrackPublished(this, publication), scope)
            }
        } finally {
            if (publication == null) {
                // Negotiation can win the race against a failed or cancelled add track request.
                // Without a publication there is no unpublish to stop the transceiver, so it
                // would hold its sender and SDP m-section until the connection closes.
                senderTransceiver?.let { createdTransceiver ->
                    val canRestorePreviousTransceiver = engine.rollbackSenderTransceiver(
                        senderTransceiver = createdTransceiver,
                        stopTransceiver = track is LocalVideoTrack,
                    )
                    val transceiver = createdTransceiver.transceiver
                    when (track) {
                        is LocalVideoTrack -> {
                            if (track.transceiver === transceiver) {
                                track.transceiver = previousTrackTransceiver.takeIf { canRestorePreviousTransceiver }
                            }
                        }

                        is LocalAudioTrack -> {
                            if (track.transceiver === transceiver) {
                                track.transceiver = previousTrackTransceiver.takeIf { canRestorePreviousTransceiver }
                            }
                            // The sender stays on a publisher that a resume renegotiates, which
                            // makes native code record for it: keep the recorder until that
                            // transport closes.
                            if (!canRestorePreviousTransceiver && !createdTransceiver.publisher.isClosed()) {
                                recorderHold?.keepForTransport()
                            }
                        }
                    }
                }
            }
        }

        return publication
    }

    private fun computeVideoEncodings(
        isScreenShare: Boolean,
        dimensions: Track.Dimensions,
        options: VideoTrackPublishOptions,
    ): List<RtpParameters.Encoding> {
        val (width, height) = dimensions
        var originalEncoding = options.videoEncoding
        val simulcast = options.simulcast
        val scalabilityMode = options.scalabilityMode

        if ((originalEncoding == null && !simulcast) || width == 0 || height == 0) {
            return emptyList()
        }

        if (originalEncoding == null) {
            originalEncoding = EncodingUtils.determineAppropriateEncoding(isScreenShare, width, height)
            LKLog.d { "using video encoding: $originalEncoding" }
        }

        val encodings = mutableListOf<RtpParameters.Encoding>()

        if (scalabilityMode != null && isSVCCodec(options.videoCodec)) {
            val rtpEncoding = originalEncoding.toRtpEncoding()
            rtpEncoding.scalabilityMode = scalabilityMode
            encodings.add(rtpEncoding)
            return encodings
        } else if (simulcast) {
            fun addEncoding(videoEncoding: VideoEncoding, scale: Double) {
                if (scale < 1.0) {
                    LKLog.w { "Discarding encoding with a scale down < 1.0: $scale." }
                    return
                }
                if (scale == 1.0 && videoEncoding !== originalEncoding) {
                    LKLog.w { "Discarding duplicate encoding with a scale down == 1.0: $scale." }
                    return
                }
                if (encodings.size >= EncodingUtils.VIDEO_RIDS.size) {
                    throw IllegalStateException("Attempting to add more encodings than we have rids for!")
                }
                // encodings is mutable, so this will grab next available rid
                val rid = EncodingUtils.VIDEO_RIDS[encodings.size]
                encodings.add(videoEncoding.toRtpEncoding(rid, scale))
            }

            val presets = options.simulcastLayers
                ?: EncodingUtils.defaultSimulcastLayers(
                    isScreenShare = isScreenShare,
                    width = width,
                    height = height,
                    originalEncoding = originalEncoding,
                )
            if (presets.isEmpty()) {
                LKLog.w { "Simulcast is enabled but an empty list was set for simulcastLayers!" }
            }

            // if resolution is high enough, we send both h and q res.
            // otherwise only send h
            val size = max(width, height)
            val maxFps = originalEncoding.maxFps
            fun calculateScaleDown(captureParam: VideoCaptureParameter): Double {
                val targetSize = max(captureParam.width, captureParam.height)
                return size / targetSize.toDouble()
            }

            // Add encodings from smallest to largest.
            val orderedPresets = presets.sortedByDescending { calculateScaleDown(it.capture) }
            val lowPreset = orderedPresets.getOrNull(0)
            val midPreset = orderedPresets.getOrNull(1)

            if (size >= 480 && lowPreset != null) {
                val lowScale = calculateScaleDown(lowPreset.capture)
                addEncoding(lowPreset.encoding.copy(maxFps = min(lowPreset.encoding.maxFps, maxFps)), lowScale)
            }
            if (size >= 960 && midPreset != null) {
                val midScale = calculateScaleDown(midPreset.capture)
                addEncoding(midPreset.encoding.copy(maxFps = min(midPreset.encoding.maxFps, maxFps)), midScale)
            }
            addEncoding(originalEncoding, 1.0)
        } else {
            encodings.add(originalEncoding.toRtpEncoding())
        }

        // Make largest size at front. addTransceiver seems to fail if ordered from smallest to largest.
        encodings.reverse()
        return encodings
    }

    private fun computeTrackBackupOptionsAndEncodings(
        track: LocalVideoTrack,
        videoCodec: VideoCodec,
        options: VideoTrackPublishOptions,
    ): Pair<VideoTrackPublishOptions, List<RtpParameters.Encoding>>? {
        if (!options.hasBackupCodec()) {
            return null
        }

        if (videoCodec.codecName != options.backupCodec?.codec) {
            LKLog.w { "Server requested different codec than specified backup. server: $videoCodec, specified: ${options.backupCodec?.codec}" }
        }

        val backupOptions = options.copy(
            videoCodec = videoCodec.codecName,
            videoEncoding = options.backupCodec!!.encoding,
        )
        val backupEncodings = computeVideoEncodings(track.options.isScreencast, track.dimensions, backupOptions)
        return backupOptions to backupEncodings
    }

    /**
     * Control who can subscribe to LocalParticipant's published tracks.
     *
     * By default, all participants can subscribe. This allows fine-grained control over
     * who is able to subscribe at a participant and track level.
     *
     * Note: if access is given at a track-level (i.e. both [allParticipantsAllowed] and
     * [ParticipantTrackPermission.allTracksAllowed] are false), any newer published tracks
     * will not grant permissions to any participants and will require a subsequent
     * permissions update to allow subscription.
     *
     * @param allParticipantsAllowed Allows all participants to subscribe all tracks.
     *  Takes precedence over [participantTrackPermissions] if set to true.
     *  By default this is set to true.
     * @param participantTrackPermissions Full list of individual permissions per
     *  participant/track. Any omitted participants will not receive any permissions.
     */
    fun setTrackSubscriptionPermissions(
        allParticipantsAllowed: Boolean,
        participantTrackPermissions: List<ParticipantTrackPermission> = emptyList(),
    ) {
        engine.updateSubscriptionPermissions(allParticipantsAllowed, participantTrackPermissions)
    }

    /**
     * Unpublish a track.
     *
     * @param stopOnUnpublish if true, stops the track after unpublishing the track. Defaults to true.
     */
    fun unpublishTrack(track: Track, stopOnUnpublish: Boolean = true) {
        val publication = localTrackPublications.firstOrNull { it.track == track }
        if (publication === null) {
            LKLog.d { "this track was never published." }
            return
        }

        val publicationJob = jobs[publication]
        if (publicationJob != null) {
            publicationJob.cancel()
            jobs.remove(publication)
        }

        val sid = publication.sid
        // The recorder hold goes with the publication, in the same step, and only from the call that
        // removed it: once the publication is gone, a publish of this track on another thread may
        // store a hold of its own.
        var hold: AudioRecorderGate.Hold? = null
        updateTrackPublications {
            if (remove(sid) != null) {
                hold = (track as? LocalAudioTrack)?.replaceRecorderHold(null)
            }
        }

        val detachesSender = engine.connectionState == ConnectionState.CONNECTED
        if (detachesSender) {
            track.rtcTrackId?.let { engine.removeTrack(it) }

            // Each publish creates a new transceiver, plus one per backup codec. Removing the
            // track from its sender doesn't release them, so they would otherwise be retained
            // until the connection closes. Stopping them releases the native resources and frees
            // the SDP m-sections for reuse. Limited to video, where this leak is significant.
            //
            // Not with retained media: there the peer connection lasts one match, so the leak
            // is bounded, while stopping a transceiver on a live connection is not safe while
            // an offer is pending or when it carries the bundle transport.
            if (track is LocalVideoTrack && !retainLocalMediaOnCleanup) {
                engine.stopTransceivers(listOfNotNull(track.transceiver) + track.simulcastTransceivers)
            }
        }
        if (track is LocalVideoTrack) {
            // Also when the connection is already gone: the transceivers died with it, and a
            // retained track must not carry them into its next publish.
            track.transceiver = null
            track.clearSimulcastCodecs()
        }
        if (track is LocalAudioTrack) {
            if (!detachesSender && engine.publisher?.isClosed() == false) {
                // Its sender stays on a publisher that is still open, as in publishTrackImpl.
                hold?.keepForTransport()
            } else {
                hold?.release()
            }
        }
        if (stopOnUnpublish) {
            track.stop()
        }
        internalListener?.onTrackUnpublished(publication, this)
        eventBus.postEvent(ParticipantEvent.LocalTrackUnpublished(this, publication), scope)
    }

    /**
     * Publish a new data payload to the room. Data will be forwarded to each participant in the room.
     * Each payload must not exceed 65535 bytes (64KB - 1) in size.
     *
     * @param data payload to send
     * @param reliability for delivery guarantee, use RELIABLE. for fastest delivery without guarantee, use LOSSY
     * @param topic the topic under which the message was published
     * @param identities list of participant identities to deliver the payload, null to deliver to everyone
     *
     * @return A [Result] that succeeds if the publish succeeded, or a failure containing the exception.
     */
    @Suppress("unused")
    @CheckResult
    suspend fun publishData(
        data: ByteArray,
        reliability: DataPublishReliability = DataPublishReliability.RELIABLE,
        topic: String? = null,
        identities: List<Identity>? = null,
    ): Result<Unit> {
        val kind = when (reliability) {
            DataPublishReliability.RELIABLE -> DataPacket.Kind.RELIABLE
            DataPublishReliability.LOSSY -> DataPacket.Kind.LOSSY
        }
        val packetBuilder = LivekitModels.UserPacket.newBuilder().apply {
            payload = ByteString.copyFrom(data)
            participantSid = sid.value
            if (topic != null) {
                setTopic(topic)
            }
            if (identities != null) {
                addAllDestinationIdentities(identities.map { it.value })
            }
        }
        val dataPacket = DataPacket.newBuilder()
            .setUser(packetBuilder)
            .setKind(kind)
            .build()

        return engine.sendData(dataPacket)
    }

    /**
     * This suspend function allows you to publish DTMF (Dual-Tone Multi-Frequency)
     * signals within a LiveKit room. The `publishDtmf` function constructs a
     * SipDTMF message using the provided code and digit, then encapsulates it
     * in a DataPacket before sending it via the engine.
     *
     * @param code an integer representing the DTMF signal code
     * @param digit the string representing the DTMF digit (e.g., "1", "#", "*")
     *
     * @return A [Result] that succeeds if the publish succeeded, or a failure containing the exception.
     */

    @Suppress("unused")
    @CheckResult
    suspend fun publishDtmf(
        code: Int,
        digit: String,
    ): Result<Unit> {
        val sipDTMF = LivekitModels.SipDTMF.newBuilder().setCode(code)
            .setDigit(digit)
            .build()

        val dataPacket = LivekitModels.DataPacket.newBuilder()
            .setSipDtmf(sipDTMF)
            .setKind(LivekitModels.DataPacket.Kind.RELIABLE)
            .build()

        return engine.sendData(dataPacket)
    }

    override fun registerRpcMethod(method: String, handler: RpcHandler) {
        rpcServerManager.registerRpcMethod(method, handler)
    }

    /**
     * Unregisters a previously registered RPC method.
     *
     * @param method The name of the RPC method to unregister
     */
    override fun unregisterRpcMethod(method: String) {
        rpcServerManager.unregisterRpcMethod(method)
    }

    internal fun handleDataPacket(packet: DataPacket) {
        when {
            // v1 RPC request
            packet.hasRpcRequest() -> {
                val rpcRequest = packet.rpcRequest
                scope.launch {
                    rpcServerManager.handleIncomingRpcRequest(
                        callerIdentity = Identity(packet.participantIdentity),
                        rpcRequest = rpcRequest,
                    )
                }
            }

            packet.hasRpcResponse() -> {
                val rpcResponse = packet.rpcResponse
                if (rpcResponse.hasError()) {
                    rpcClientManager.handleIncomingRpcResponseFailure(
                        rpcResponse.requestId,
                        RpcError.fromProto(rpcResponse.error),
                    )
                } else {
                    // v1 RPC response
                    rpcClientManager.handleIncomingRpcResponseSuccess(
                        rpcResponse.requestId,
                        if (rpcResponse.hasPayload()) rpcResponse.payload else "",
                    )
                }
            }

            packet.hasRpcAck() -> {
                rpcClientManager.handleIncomingRpcAck(packet.rpcAck.requestId)
            }
        }
    }

    override suspend fun performRpc(
        destinationIdentity: Identity,
        method: String,
        payload: String,
        responseTimeout: Duration,
        maxRoundTripLatency: Duration,
    ): String = rpcClientManager.performRpc(destinationIdentity, method, payload, responseTimeout, maxRoundTripLatency)

    internal fun handleParticipantDisconnect(identity: Identity) {
        rpcClientManager.handleParticipantDisconnect(identity)
    }

    internal fun failAllPendingRpcs() {
        rpcClientManager.failAllPending()
    }

    /**
     * @suppress
     */
    @VisibleForTesting
    override fun updateFromInfo(info: LivekitModels.ParticipantInfo) {
        super.updateFromInfo(info)

        // detect tracks that have mute status mismatched on server
        for (ti in info.tracksList) {
            val publication = this.trackPublications[ti.sid] as? LocalTrackPublication ?: continue
            val localMuted = publication.muted
            if (ti.muted != localMuted) {
                engine.updateMuteStatus(sid.value, localMuted)
            }
        }
    }

    /**
     * Updates the metadata of the local participant.  Changes will not be reflected until the
     * server responds confirming the update.
     * Note: this requires `CanUpdateOwnMetadata` permission encoded in the token.
     * @param metadata
     */
    fun updateMetadata(metadata: String) {
        this.engine.client.sendUpdateLocalMetadata(metadata, name)
    }

    /**
     * Updates the name of the local participant. Changes will not be reflected until the
     * server responds confirming the update.
     * Note: this requires `CanUpdateOwnMetadata` permission encoded in the token.
     * @param name
     */
    fun updateName(name: String) {
        this.engine.client.sendUpdateLocalMetadata(metadata, name)
    }

    /**
     * Set or update participant attributes. It will make updates only to keys that
     * are present in [attributes], and will not override others.
     *
     * To delete a value, set the value to an empty string.
     *
     * Note: this requires `canUpdateOwnMetadata` permission.
     * @param attributes attributes to update
     */
    fun updateAttributes(attributes: Map<String, String>) {
        this.engine.client.sendUpdateLocalMetadata(metadata, name, attributes)
    }

    internal fun onRemoteMuteChanged(trackSid: String, muted: Boolean) {
        val pub = trackPublications[trackSid]
        pub?.muted = muted
    }

    internal fun handleSubscribedQualityUpdate(subscribedQualityUpdate: LivekitRtc.SubscribedQualityUpdate) {
        if (!dynacast) {
            return
        }

        val trackSid = subscribedQualityUpdate.trackSid
        val subscribedCodecs = subscribedQualityUpdate.subscribedCodecsList
        val qualities = subscribedQualityUpdate.subscribedQualitiesList
        val pub = trackPublications[trackSid] as? LocalTrackPublication ?: return
        val track = pub.track as? LocalVideoTrack ?: return
        val options = pub.options as? VideoTrackPublishOptions ?: return

        if (subscribedCodecs.isNotEmpty()) {
            val newCodecs = track.setPublishingCodecs(subscribedCodecs)
            for (codec in newCodecs) {
                if (isBackupCodec(codec.codecName)) {
                    LKLog.d { "publish $codec for $trackSid" }
                    publishAdditionalCodecForTrack(track, codec, options)
                }
            }
        }
        if (qualities.isNotEmpty()) {
            track.setPublishingLayers(qualities)
        }
    }

    private fun publishAdditionalCodecForTrack(track: LocalVideoTrack, codec: VideoCodec, options: VideoTrackPublishOptions) {
        val existingPublication = trackPublications[track.sid] ?: run {
            LKLog.w { "attempting to publish additional codec for non-published track?!" }
            return
        }

        val result = computeTrackBackupOptionsAndEncodings(track, codec, options) ?: run {
            LKLog.i { "backup codec has been disabled, ignoring request to add additional codec for track" }
            return
        }
        val (newOptions, newEncodings) = result
        // A duplicate SubscribedQualityUpdate can request a codec that is already being
        // published (or mid-publish, before the sender is attached). Treat it as a no-op
        // instead of throwing, so a repeated update doesn't crash the session.
        val simulcastTrack = track.addSimulcastTrack(codec, newEncodings) ?: return

        val transceiverInit = RtpTransceiverInit(
            RtpTransceiver.RtpTransceiverDirection.SEND_ONLY,
            listOf(this.sid.value),
            newEncodings,
        )

        scope.launch {
            // A closing session, or one rebuilding its publisher, gets the codec with the next publish.
            if (!engine.isPublishable) {
                LKLog.d { "not publishing $codec for track ${track.sid}: not connected" }
                return@launch
            }
            val cid = simulcastTrack.rtcTrackId ?: run {
                LKLog.w { "couldn't publish $codec for track ${track.sid}: the track has no id" }
                return@launch
            }
            try {
                val transceiver = engine.createSenderTransceiver(track.rtcTrack, transceiverInit)?.transceiver
                if (transceiver == null) {
                    LKLog.w { "couldn't create new transceiver! $codec" }
                    return@launch
                }
                simulcastTrack.transceiver = transceiver
                val trackRequest = AddTrackRequest.newBuilder().apply {
                    sid = existingPublication.sid
                    muted = !track.enabled
                    source = existingPublication.source.toProto()
                    addSimulcastCodecs(
                        with(SimulcastCodec.newBuilder()) {
                            this@with.codec = codec.codecName
                            this@with.cid = transceiver.sender.id()
                            build()
                        },
                    )
                    addAllLayers(
                        EncodingUtils.videoLayersFromEncodings(
                            track.dimensions.width,
                            track.dimensions.height,
                            newEncodings,
                            isSVCCodec(codec.codecName),
                        ),
                    )
                }
                // Structured, so that a failure of either half surfaces here as one exception: a
                // failed child of a plain launch fails the launch even when its await() is caught.
                val trackInfo = coroutineScope {
                    // addTrack installs its waiter and sends the request before its first suspension.
                    val publishJob = async(start = CoroutineStart.UNDISPATCHED) {
                        engine.addTrack(
                            cid = cid,
                            name = existingPublication.name,
                            kind = existingPublication.kind.toProto(),
                            stream = options.stream,
                            builder = trackRequest,
                        )
                    }
                    transceiver.sortVideoCodecPreferences(newOptions.videoCodec, capabilitiesGetter)
                    simulcastTrack.sender = transceiver.sender

                    // The backup codec has its own sender, so it needs the same degradation
                    // preference as the primary applied explicitly. Resolve the source the same
                    // way the primary publish did, rather than reading it back off the
                    // publication, so the two encoders can't disagree.
                    transceiver.applyDegradationPreference(
                        newOptions.degradationPreference,
                        resolveVideoTrackSource(track, newOptions),
                    )

                    engine.negotiatePublisher()
                    publishJob.await()
                }
                LKLog.d { "published $codec for track ${track.sid}, $trackInfo" }
            } catch (e: TrackException.PublishException) {
                // Its AddTrack was aborted with the signal session: a routine drop.
                LKLog.w(e) { "couldn't publish $codec for track ${track.sid}: the connection went away" }
            } catch (e: Exception) {
                e.rethrowIfCancellationSignal()
                containBackupCodecFailure(codec, track, e)
            }
        }
    }

    /**
     * A backup codec publish of [track] failed with [e]. A routine drop when the session closed, or
     * began rebuilding its publisher, meanwhile; otherwise unexpected, and reported.
     */
    private fun containBackupCodecFailure(codec: VideoCodec, track: LocalVideoTrack, e: Exception) {
        if (!engine.isPublishable) {
            LKLog.w(e) { "couldn't publish $codec for track ${track.sid}: the connection went away" }
        } else {
            reportContainedFailure(BACKUP_CODEC_FAILURE_SITE, e) { "exception when publishing $codec for track ${track.sid}" }
        }
    }

    internal fun handleLocalTrackUnpublished(unpublishedResponse: LivekitRtc.TrackUnpublishedResponse) {
        val pub = trackPublications[unpublishedResponse.trackSid]
        val track = pub?.track
        if (track == null) {
            LKLog.w { "Received unpublished track response for unknown or non-published track: ${unpublishedResponse.trackSid}" }
            return
        }

        unpublishTrack(track)
    }

    internal fun prepareForFullReconnect() {
        var pubs: List<LocalTrackPublication> = emptyList()
        updateTrackPublications {
            pubs = values.mapNotNull { it as? LocalTrackPublication }
            clear()
        }

        // Merge with any tracks still parked from an earlier aborted attempt, so
        // repeated reconnects/switches never lose a publication.
        synchronized(republishLock) {
            parkLocked(pubs)
        }

        for (publication in pubs) {
            // Otherwise leaked on every reconnect and switch: unpublishTrack no longer finds
            // these publications, so it never gets to cancel their jobs.
            jobs.remove(publication)?.cancel()
            internalListener?.onTrackUnpublished(publication, this)
            eventBus.postEvent(ParticipantEvent.LocalTrackUnpublished(this, publication), scope)
        }
    }

    /**
     * Republishes the parked publications, after a full reconnect or a room switch.
     *
     * Only a cancellation (or an [Error]) ends it early; a track that fails otherwise is reported
     * and handled like a refused publish. Whatever it did not republish stays parked for the next
     * attempt, unless a cleanup released the parked publications in the meantime.
     */
    internal suspend fun republishTracks() {
        val generation: Int
        val remaining: MutableList<LocalTrackPublication>
        synchronized(republishLock) {
            generation = republishGeneration
            remaining = republishes.orEmpty().toMutableList()
            republishes = null
        }

        val failed = mutableListOf<LocalTrackPublication>()
        try {
            while (remaining.isNotEmpty()) {
                // A cancelled reconnect or switch must not go on to the next track, which may
                // start the microphone for a session that is closing.
                currentCoroutineContext().ensureActive()
                val publication = remaining.first()
                if (!republishTrackContained(publication)) {
                    failed.add(publication)
                }
                remaining.removeAt(0)
            }
        } catch (e: Throwable) {
            // Re-park the unfinished remainder so the next attempt republishes it.
            parkForRepublish(failed + remaining, generation)
            throw e
        }
        parkForRepublish(failed, generation)
    }

    /**
     * [republishTrack], with an unexpected failure handled like a refused publish: reported, and
     * parked again with retained media, stopped otherwise.
     *
     * @return false when the track should be tried again by the next reconnect or switch.
     */
    private suspend fun republishTrackContained(pub: LocalTrackPublication): Boolean {
        return try {
            republishTrack(pub)
        } catch (e: Exception) {
            e.rethrowIfCancellationSignal()
            reportContainedFailure(REPUBLISH_FAILURE_SITE, e) { "Republishing ${pub.sid} failed." }
            val track = pub.track ?: return true
            val failure = TrackException.PublishException("Republish failed", e)
            eventBus.postEvent(ParticipantEvent.LocalTrackPublicationFailed(this, track, failure), scope)
            if (retainLocalMediaOnCleanup) {
                false
            } else {
                stopQuietly(track)
                true
            }
        }
    }

    /**
     * Parks [pubs] for the next reconnect or switch, next to whatever was parked in the meantime.
     * When a cleanup has released the parked publications since [generation], they are not parked:
     * their tracks are released as that cleanup would have, unless media is retained.
     */
    private fun parkForRepublish(pubs: List<LocalTrackPublication>, generation: Int) {
        if (pubs.isEmpty()) {
            return
        }
        val parked = synchronized(republishLock) {
            val current = generation == republishGeneration
            if (current) {
                parkLocked(pubs)
            }
            current
        }
        if (parked) {
            return
        }
        LKLog.d { "Not parking ${pubs.size} publication(s): the local participant was cleaned up meanwhile." }
        if (!retainLocalMediaOnCleanup) {
            pubs.mapNotNull { it.track }.forEach { releaseTrack(it) }
        }
    }

    /**
     * Adds [pubs] to the parked publications, keeping the one already parked for a track. Called
     * with [republishLock] held.
     */
    private fun parkLocked(pubs: List<LocalTrackPublication>) {
        val parked = republishes.orEmpty()
        val parkedTracks = parked.mapNotNull { it.track }.toSet()
        republishes = parked + pubs.filter { it.track !in parkedTracks }
    }

    /**
     * @return false when the track should be tried again by the next reconnect or switch.
     */
    private suspend fun republishTrack(pub: LocalTrackPublication): Boolean {
        val track = pub.track ?: return true
        unpublishTrack(track, false)
        // Cannot publish muted tracks.
        if (pub.muted) {
            return true
        }
        val success = when (track) {
            is LocalAudioTrack -> publishAudioTrack(track, pub.options as AudioTrackPublishOptions, null)
            is LocalVideoTrack -> publishVideoTrack(track, pub.options as VideoTrackPublishOptions, null)
            else -> throw IllegalStateException("LocalParticipant has a non local track publish?")
        }
        if (success) {
            return true
        }
        if (retainLocalMediaOnCleanup) {
            // Retained media keeps running and stays parked. Dropping it here would leave
            // every later match without the track until the app publishes it again.
            return false
        }
        track.stop()
        return true
    }

    internal fun onLocalTrackSubscribed(publication: LocalTrackPublication) {
        if (!trackPublications.containsKey(publication.sid)) {
            LKLog.w { "Could not find local track publication for subscribed event " }
            return
        }

        eventBus.postEvent(ParticipantEvent.LocalTrackSubscribed(this, publication), scope)
    }

    internal fun setEnabledPublishCodecs(codecs: List<Codec>) {
        synchronized(enabledPublishVideoCodecs) {
            enabledPublishVideoCodecs.clear()
            enabledPublishVideoCodecs.addAll(
                codecs.filter { codec ->
                    codec.mime.split('/')
                        .takeIf { it.isNotEmpty() }
                        ?.get(0)
                        ?.lowercase() == "video"
                },
            )
        }
    }

    /**
     * @suppress
     */
    fun cleanup() {
        if (retainLocalMediaOnCleanup) {
            cleanupRetainingLocalMedia()
        } else {
            cleanupReleasingLocalMedia()
        }
    }

    private fun cleanupReleasingLocalMedia() {
        for (pub in trackPublications.values) {
            val track = pub.track ?: continue

            // Stopping and unpublishing go through the engine and the webrtc layer, either
            // of which can throw if the underlying objects were already released. Cleanup
            // must carry on to the remaining tracks regardless.
            try {
                track.stop()
                unpublishTrack(track, stopOnUnpublish = false)
            } catch (e: Exception) {
                LKLog.d(e) { "Exception thrown when unpublishing local participant track $pub:" }
            }

            // We have the original track object reference, meaning we own it. Dispose here.
            try {
                track.dispose()
                if (track === defaultAudioTrack) {
                    defaultAudioTrack = null
                } else if (track === defaultVideoTrack) {
                    defaultVideoTrack = null
                }
            } catch (e: Exception) {
                LKLog.d(e) { "Exception thrown when cleaning up local participant track $pub:" }
            }
        }

        disposeUnrepublishedTracks()

        try {
            defaultAudioTrack?.dispose()
        } catch (_: Exception) {
            // Possible double dispose, ignore.
        }
        try {
            defaultVideoTrack?.dispose()
        } catch (_: Exception) {
            // Possible double dispose, ignore.
        }
        defaultAudioTrack = null
        defaultVideoTrack = null
    }

    /**
     * Disposes tracks that were saved for republishing but never got republished.
     * This happens when reconnection fails after prepareForFullReconnect() was called.
     */
    private fun disposeUnrepublishedTracks() {
        val republishesToDispose = synchronized(republishLock) {
            republishGeneration++
            republishes.orEmpty().also { republishes = null }
        }
        for (pub in republishesToDispose) {
            val track = pub.track ?: continue
            releaseTrack(track)
        }
    }

    private fun stopQuietly(track: Track) {
        try {
            track.stop()
        } catch (e: Exception) {
            LKLog.d(e) { "Exception stopping republish track:" }
        }
    }

    /**
     * Stops and disposes a track parked for a republish that will not happen.
     */
    private fun releaseTrack(track: Track) {
        stopQuietly(track)
        try {
            track.dispose()
        } catch (e: Exception) {
            LKLog.d(e) { "Exception disposing republish track:" }
        }
    }

    /**
     * Unpublishes all tracks without stopping or disposing them, keeping the capture
     * pipeline (camera/mic) hot for the next connection. Tracks are only released by
     * a later [cleanup] with [retainLocalMediaOnCleanup] disabled.
     *
     * Non-default tracks provided by the app are treated as caller-owned in this mode.
     */
    private fun cleanupRetainingLocalMedia() {
        for (pub in trackPublications.values) {
            val track = pub.track ?: continue
            try {
                unpublishTrack(track, stopOnUnpublish = false)
            } catch (e: Exception) {
                LKLog.d(e) { "Exception thrown when unpublishing local participant track $pub:" }
            }
        }
        synchronized(republishLock) {
            republishGeneration++
            republishes = null
        }
    }

    /**
     * @suppress
     */
    override fun dispose() {
        cleanup()
        enabledPublishVideoCodecs.clear()
        clientProtocol = ClientProtocolVersion.DEFAULT.value
        super.dispose()
    }

    interface PublishListener {
        fun onPublishSuccess(publication: TrackPublication) {}
        fun onPublishFailure(exception: Exception) {}
    }

    @AssistedFactory
    interface Factory {
        fun create(dynacast: Boolean): LocalParticipant
    }
}

internal fun LocalParticipant.publishTracksInfo(): List<LivekitRtc.TrackPublishedResponse> {
    return trackPublications.values.mapNotNull { trackPub ->
        // The recorded id: the app may have disposed a track that is still published.
        val cid = trackPub.track?.rtcTrackId ?: return@mapNotNull null

        LivekitRtc.TrackPublishedResponse.newBuilder()
            .setCid(cid)
            .setTrack(trackPub.trackInfo)
            .build()
    }
}

interface TrackPublishOptions {
    /**
     * The name of the track.
     */
    val name: String?

    /**
     * The source of a track, camera, microphone or screen.
     */
    val source: Track.Source?

    /**
     * The stream name for the track. Audio and video tracks with the same stream
     * name will be placed in the same `MediaStream` and offer better synchronization.
     *
     * By default, camera and microphone will be placed in the same stream.
     */
    val stream: String?
}

abstract class BaseVideoTrackPublishOptions {
    abstract val videoEncoding: VideoEncoding?
    abstract val simulcast: Boolean

    /**
     * The video codec to use if available.
     *
     * Defaults to VP8.
     *
     * @see [VideoCodec]
     */
    abstract val videoCodec: String

    /**
     * scalability mode for svc codecs, defaults to 'L3T3'.
     * for svc codecs, simulcast is disabled.
     */
    abstract val scalabilityMode: String?

    /**
     * Multi-codec Simulcast
     *
     * Codecs such as VP9 and AV1 are not supported by all clients. When backupCodec is
     * set, when an incompatible client attempts to subscribe to the track, LiveKit
     * will automatically publish a secondary track encoded with the backup codec.
     */
    abstract val backupCodec: BackupVideoCodec?

    /**
     * Controls how the encoder trades off between resolution and framerate
     * when bandwidth is constrained.
     *
     * - MAINTAIN_FRAMERATE: Prioritizes framerate, reduces resolution if needed
     * - MAINTAIN_RESOLUTION: Prioritizes resolution, drops frames if needed
     * - BALANCED: Balances between both
     *
     * If not set (null), the SDK uses defaults based on track source:
     * - Camera: MAINTAIN_FRAMERATE (smoother video for real-time communication)
     * - Screen share: MAINTAIN_RESOLUTION (clarity is critical for text/UI)
     * - Other/unknown: BALANCED
     *
     * Note that a preference is always applied to video senders, so leaving this null
     * selects the source-based default above rather than deferring to WebRTC's own
     * implicit choice.
     */
    abstract val degradationPreference: RtpParameters.DegradationPreference?

    /**
     * Up to two additional simulcast layers to publish in addition to the original
     * Track. Layers should be ordered from smallest to largest. Layers beyond the
     * first two will be ignored. Any layers that have larger resolutions than the
     * source resolution will also be ignored.
     *
     * When set to null, it defaults to H180 and H360.
     */
    abstract val simulcastLayers: List<VideoPreset>?
}

// Remember when adding any defaults to add it in the copy constructor of VideoTrackPublishOptions.
data class VideoTrackPublishDefaults(
    override val videoEncoding: VideoEncoding? = null,
    override val simulcast: Boolean = true,
    override val videoCodec: String = VideoCodec.VP8.codecName,
    override val scalabilityMode: String? = null,
    override val backupCodec: BackupVideoCodec? = null,
    override val degradationPreference: RtpParameters.DegradationPreference? = null,
    override val simulcastLayers: List<VideoPreset>? = null,
) : BaseVideoTrackPublishOptions()

data class VideoTrackPublishOptions(
    override val name: String? = null,
    override val videoEncoding: VideoEncoding? = null,
    override val simulcast: Boolean = true,
    override val videoCodec: String = VideoCodec.VP8.codecName,
    override val scalabilityMode: String? = null,
    override val backupCodec: BackupVideoCodec? = null,
    override val source: Track.Source? = null,
    override val stream: String? = null,
    override val degradationPreference: RtpParameters.DegradationPreference? = null,
    override val simulcastLayers: List<VideoPreset>? = null,
) : BaseVideoTrackPublishOptions(), TrackPublishOptions {
    constructor(
        name: String? = null,
        base: BaseVideoTrackPublishOptions,
        source: Track.Source? = null,
        stream: String? = null,
    ) : this(
        name = name,
        videoEncoding = base.videoEncoding,
        simulcast = base.simulcast,
        videoCodec = base.videoCodec,
        scalabilityMode = base.scalabilityMode,
        backupCodec = base.backupCodec,
        source = source,
        stream = stream,
        degradationPreference = base.degradationPreference,
        simulcastLayers = base.simulcastLayers,
    )

    fun createBackupOptions(): VideoTrackPublishOptions? {
        return if (hasBackupCodec()) {
            copy(
                videoCodec = backupCodec!!.codec,
                videoEncoding = backupCodec.encoding,
            )
        } else {
            null
        }
    }
}

data class BackupVideoCodec(
    val codec: String = "vp8",
    val encoding: VideoEncoding? = null,
    val simulcast: Boolean = true,
)

abstract class BaseAudioTrackPublishOptions {
    /**
     * The target audioBitrate to use.
     */
    abstract val audioBitrate: Int?

    /**
     * dtx (Discontinuous Transmission of audio), enabled by default for mono tracks.
     */
    abstract val dtx: Boolean

    /**
     * red (Redundant Audio Data), enabled by default for mono tracks.
     */
    abstract val red: Boolean

    /**
     * preconnect buffer, starts the audio track and buffers it prior to connection,
     * in order to send it to agents that connect afterwards. Improves perceived
     * connection time.
     */
    abstract val preconnect: Boolean
}

enum class AudioPresets(
    val maxBitrate: Int,
) {
    TELEPHONE(12_000),
    SPEECH(24_000),
    MUSIC(48_000),
    MUSIC_STEREO(64_000),
    MUSIC_HIGH_QUALITY(96_000),
    MUSIC_HIGH_QUALITY_STEREO(128_000)
}

// Remember when adding any defaults to add it in the copy constructor of VideoTrackPublishOptions.
/**
 * Default options for publishing an audio track.
 */
data class AudioTrackPublishDefaults(
    override val audioBitrate: Int? = AudioPresets.MUSIC.maxBitrate,
    override val dtx: Boolean = true,
    override val red: Boolean = true,
    override val preconnect: Boolean = false,
) : BaseAudioTrackPublishOptions()

/**
 * Options for publishing an audio track.
 */
data class AudioTrackPublishOptions(
    override val name: String? = null,
    override val audioBitrate: Int? = null,
    override val dtx: Boolean = true,
    override val red: Boolean = true,
    override val source: Track.Source? = null,
    override val stream: String? = null,
    override val preconnect: Boolean = false,
) : BaseAudioTrackPublishOptions(), TrackPublishOptions {
    constructor(
        name: String? = null,
        base: BaseAudioTrackPublishOptions,
        source: Track.Source? = null,
        stream: String? = null,
    ) : this(
        name = name,
        audioBitrate = base.audioBitrate,
        dtx = base.dtx,
        red = base.red,
        source = source,
        stream = stream,
    )

    internal fun getFeaturesList(): Set<AudioTrackFeature> {
        val features = mutableSetOf<AudioTrackFeature>()
        if (!dtx) {
            features.add(AudioTrackFeature.TF_NO_DTX)
        }
        if (preconnect) {
            features.add(AudioTrackFeature.TF_PRECONNECT_BUFFER)
        }
        return features
    }
}

data class ParticipantTrackPermission(
    /**
     * The participant identity this permission applies to.
     * You can either provide this or `participantSid`
     */
    val participantIdentity: String? = null,
    /**
     * The participant id this permission applies to.
     */
    val participantSid: String? = null,
    /**
     * If set to true, the target participant can subscribe to all tracks from the local participant.
     *
     * Takes precedence over [allowedTrackSids].
     */
    val allTracksAllowed: Boolean = false,
    /**
     * The list of track ids that the target participant can subscribe to.
     */
    val allowedTrackSids: List<String> = emptyList(),
) {
    init {
        if (participantIdentity == null && participantSid == null) {
            throw IllegalArgumentException("Either identity or sid must be provided.")
        }
    }

    internal fun toProto(): LivekitRtc.TrackPermission {
        return LivekitRtc.TrackPermission.newBuilder()
            .setParticipantIdentity(participantIdentity)
            .setParticipantSid(participantSid)
            .setAllTracks(allTracksAllowed)
            .addAllTrackSids(allowedTrackSids)
            .build()
    }
}

internal fun VideoTrackPublishOptions.hasBackupCodec(): Boolean {
    return backupCodec?.codec != null && videoCodec != backupCodec.codec
}

private val backupCodecs = listOf(VideoCodec.VP8.codecName, VideoCodec.H264.codecName)
private fun isBackupCodec(codecName: String) = backupCodecs.contains(codecName)

private const val STALE_RECORDER_HOLD_MESSAGE = "The connection changed while the microphone was starting"

/** Where a republish's unexpected failure is reported, see [reportContainedFailure]. */
private const val REPUBLISH_FAILURE_SITE = "LocalParticipant.republish"

/** Where a backup codec publish's unexpected failure is reported, see [reportContainedFailure]. */
private const val BACKUP_CODEC_FAILURE_SITE = "LocalParticipant.backupCodec"

/**
 * Resolves the [Track.Source] a video track is published under: the explicitly requested
 * source if any, otherwise inferred from whether the track is backed by a screencast source.
 */
private fun resolveVideoTrackSource(track: LocalVideoTrack, options: VideoTrackPublishOptions): Track.Source {
    return options.source ?: if (track.options.isScreencast) {
        Track.Source.SCREEN_SHARE
    } else {
        Track.Source.CAMERA
    }
}

/**
 * Returns the appropriate degradation preference for a video track based on its source.
 *
 * - Camera: MAINTAIN_FRAMERATE (smoother video for real-time communication)
 * - Screen share: MAINTAIN_RESOLUTION (clarity is critical for reading text/UI)
 * - Other/unknown: BALANCED
 *
 * Any other source means the application declined to declare a motion-vs-detail intent,
 * so this falls back to BALANCED, the preference the WebRTC spec mandates as the default.
 * This deliberately does not defer to libwebrtc's implicit derivation, which keys off the
 * native source's is_screencast flag: custom feeds report is_screencast = false regardless
 * of content (see VideoFrameCapturer/BitmapFrameCapturer), so deferring would resolve to
 * MAINTAIN_FRAMERATE for every custom feed rather than recovering any real intent.
 *
 * This is the intended behavior across LiveKit client SDKs; client-sdk-js
 * (`getDefaultDegradationPreference` in publishUtils.ts) and the Rust SDK
 * (`get_default_degradation_preference` in room/options.rs) use the same mapping.
 */
private fun getDefaultDegradationPreference(source: Track.Source): RtpParameters.DegradationPreference {
    return when (source) {
        Track.Source.CAMERA -> RtpParameters.DegradationPreference.MAINTAIN_FRAMERATE
        Track.Source.SCREEN_SHARE -> RtpParameters.DegradationPreference.MAINTAIN_RESOLUTION
        else -> RtpParameters.DegradationPreference.BALANCED
    }
}

/**
 * Applies [preference] to this transceiver's sender, falling back to the
 * source-based default from [getDefaultDegradationPreference].
 *
 * Degradation preference is a property of the sender, not of the track, so every
 * sender feeding from a track needs it applied separately. In particular the backup
 * codec gets its own transceiver over the same rtc track, and would otherwise let
 * libwebrtc resolve a preference implicitly from the native source's is_screencast
 * flag, diverging from the primary encoder.
 */
private fun RtpTransceiver.applyDegradationPreference(
    preference: RtpParameters.DegradationPreference?,
    source: Track.Source,
) {
    val rtpParameters = sender.parameters
    rtpParameters.degradationPreference = preference ?: getDefaultDegradationPreference(source)
    sender.parameters = rtpParameters
}

/**
 * A handler that processes an RPC request and returns a string
 * that will be sent back to the requester. The payload must
 * be less than 15KB in size.
 *
 * Throwing an [RpcError] will send the error back to the requester.
 *
 * @see [LocalParticipant.registerRpcMethod]
 */
typealias RpcHandler = suspend (RpcInvocationData) -> String

data class RpcInvocationData(
    /**
     *  A unique identifier for this RPC request
     */
    val requestId: String,
    /**
     * The identity of the RemoteParticipant who initiated the RPC call
     */
    val callerIdentity: Participant.Identity,
    /**
     * The data sent by the caller (as a string)
     */
    val payload: String,
    /**
     * The maximum time available to return a response
     */
    val responseTimeout: Duration,
)
