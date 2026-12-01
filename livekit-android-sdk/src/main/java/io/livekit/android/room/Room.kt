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

@file:Suppress("unused")

package io.livekit.android.room

import android.content.Context
import android.net.ConnectivityManager.NetworkCallback
import android.net.Network
import android.os.Looper
import androidx.annotation.VisibleForTesting
import dagger.assisted.Assisted
import dagger.assisted.AssistedFactory
import dagger.assisted.AssistedInject
import io.livekit.android.ConnectOptions
import io.livekit.android.LiveKit
import io.livekit.android.LiveKitOverrides
import io.livekit.android.RoomOptions
import io.livekit.android.Version
import io.livekit.android.audio.AudioHandler
import io.livekit.android.audio.AudioProcessingController
import io.livekit.android.audio.AudioRecorderGate
import io.livekit.android.audio.AudioSwitchHandler
import io.livekit.android.audio.AuthedAudioProcessingController
import io.livekit.android.audio.CommunicationWorkaround
import io.livekit.android.audio.startPreconnectAudioJob
import io.livekit.android.coroutines.logQuietly
import io.livekit.android.coroutines.reportContainedFailure
import io.livekit.android.coroutines.sdkCoroutineScope
import io.livekit.android.dagger.InjectionNames
import io.livekit.android.e2ee.E2EEManager
import io.livekit.android.e2ee.E2EEOptions
import io.livekit.android.events.BroadcastEventBus
import io.livekit.android.events.DisconnectReason
import io.livekit.android.events.ParticipantEvent
import io.livekit.android.events.RoomEvent
import io.livekit.android.events.collect
import io.livekit.android.memory.CloseableManager
import io.livekit.android.renderer.TextureViewRenderer
import io.livekit.android.room.datastream.incoming.IncomingDataStreamManager
import io.livekit.android.room.metrics.collectMetrics
import io.livekit.android.room.network.NetworkCallbackManagerFactory
import io.livekit.android.room.network.ReconnectPolicy
import io.livekit.android.room.participant.AudioTrackPublishDefaults
import io.livekit.android.room.participant.ConnectionQuality
import io.livekit.android.room.participant.LocalParticipant
import io.livekit.android.room.participant.Participant
import io.livekit.android.room.participant.ParticipantListener
import io.livekit.android.room.participant.RemoteParticipant
import io.livekit.android.room.participant.RpcHandler
import io.livekit.android.room.participant.VideoTrackPublishDefaults
import io.livekit.android.room.participant.publishTracksInfo
import io.livekit.android.room.provisions.LKObjects
import io.livekit.android.room.rpc.RPC_REQUEST_DATA_STREAM_TOPIC
import io.livekit.android.room.rpc.RPC_RESPONSE_DATA_STREAM_TOPIC
import io.livekit.android.room.rpc.RpcClientManager
import io.livekit.android.room.rpc.RpcManager
import io.livekit.android.room.rpc.RpcServerManager
import io.livekit.android.room.track.LocalAudioTrackOptions
import io.livekit.android.room.track.LocalTrackPublication
import io.livekit.android.room.track.LocalVideoTrackOptions
import io.livekit.android.room.track.RemoteTrackPublication
import io.livekit.android.room.track.Track
import io.livekit.android.room.track.TrackPublication
import io.livekit.android.room.types.toSDKType
import io.livekit.android.room.util.ConnectionWarmer
import io.livekit.android.util.FlowObservable
import io.livekit.android.util.LKLog
import io.livekit.android.util.LoggingLevel
import io.livekit.android.util.TimeoutException
import io.livekit.android.util.flow
import io.livekit.android.util.flowDelegate
import io.livekit.android.util.invoke
import io.livekit.android.util.rethrowIfCancellationSignal
import io.livekit.android.util.withDeadline
import io.livekit.android.webrtc.getFilteredStats
import io.livekit.android.webrtc.peerconnection.RTC_EXECUTOR_THREADNAME_PREFIX
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.filterNotNull
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.serialization.Serializable
import livekit.LivekitModels
import livekit.LivekitRtc
import livekit.org.webrtc.EglBase
import livekit.org.webrtc.MediaStream
import livekit.org.webrtc.MediaStreamTrack
import livekit.org.webrtc.RTCStatsCollectorCallback
import livekit.org.webrtc.RendererCommon
import livekit.org.webrtc.RtpReceiver
import livekit.org.webrtc.SurfaceViewRenderer
import livekit.org.webrtc.audio.AudioDeviceModule
import java.net.URI
import java.util.Date
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import javax.inject.Named
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/**
 * A LiveKit room, created with [LiveKit.create]. Join it with [connect], and follow it through
 * [state] and [events].
 *
 * ```
 * val room = LiveKit.create(appContext, RoomOptions(enableMetrics = false))
 * // Or, on an existing room:
 * room.enableMetrics = false
 *
 * coroutineScope.launch {
 *     room.events.collect { event ->
 *         // An event of a session that has ended can arrive after the next connect has started.
 *         if (event.sessionId == room.sessionId) {
 *             // Handle the event.
 *         }
 *     }
 * }
 * room.connect(url, token)
 * ```
 */
class Room
@AssistedInject
constructor(
    @Assisted private val context: Context,
    internal val engine: RTCEngine,
    private val eglBase: EglBase,
    localParticipantFactory: LocalParticipant.Factory,
    private val defaultsManager: DefaultsManager,
    @Named(InjectionNames.DISPATCHER_DEFAULT)
    private val defaultDispatcher: CoroutineDispatcher,
    @Named(InjectionNames.DISPATCHER_IO)
    private val ioDispatcher: CoroutineDispatcher,
    /**
     * The [AudioHandler] for setting up the audio as need.
     *
     * By default, this is an instance of [AudioSwitchHandler].
     *
     * This can be substituted for your own custom implementation through
     * [LiveKitOverrides.audioOptions] when creating the room with [LiveKit.create].
     *
     * @see [audioSwitchHandler]
     * @see [AudioSwitchHandler]
     */
    val audioHandler: AudioHandler,
    private val closeableManager: CloseableManager,
    private val e2EEManagerFactory: E2EEManager.Factory,
    private val communicationWorkaround: CommunicationWorkaround,
    val audioProcessingController: AudioProcessingController,
    /**
     * A holder for objects that are used internally within LiveKit.
     */
    val lkObjects: LKObjects,
    networkCallbackManagerFactory: NetworkCallbackManagerFactory,
    private val audioDeviceModule: AudioDeviceModule,
    private val regionUrlProviderFactory: RegionUrlProvider.Factory,
    private val connectionWarmer: ConnectionWarmer,
    private val recorderGate: AudioRecorderGate,
    private val incomingDataStreamManager: IncomingDataStreamManager,
    private val rpcClientManager: RpcClientManager,
    private val rpcServerManager: RpcServerManager,
    private val remoteParticipantFactory: RemoteParticipant.Factory,
) : RTCEngine.Listener, ParticipantListener, RpcManager, IncomingDataStreamManager by incomingDataStreamManager {

    private lateinit var coroutineScope: CoroutineScope
    private val eventBus = BroadcastEventBus<RoomEvent>()

    /**
     * Events about this room, its participants and tracks. See [RoomEvent].
     *
     * There is no replay: a collector only receives the events posted after it subscribed, so
     * start collecting before calling [connect]. Events are delivered asynchronously, on the
     * collector's own dispatcher, and events of different kinds are not guaranteed to arrive in
     * the order they happened. The events of a teardown ([RoomEvent.TrackUnsubscribed],
     * [RoomEvent.TrackUnpublished], [RoomEvent.ParticipantDisconnected] and finally
     * [RoomEvent.Disconnected]) can arrive after [disconnect] or [release] has returned, and after
     * the next [connect] has started; [RoomEvent.sessionId] and [sessionId] tell sessions apart.
     */
    val events = eventBus.readOnly()

    /**
     * Identifies the current session: 0 until the first [connect], then incremented each time
     * [connect] or [switchRoom] starts a session, including one that then fails. Reconnecting
     * keeps it.
     *
     * Every [RoomEvent] carries the session it belongs to as [RoomEvent.sessionId]. Since events
     * are delivered asynchronously, one of a session that has already ended can reach a collector
     * after the next [connect] or [switchRoom] has started:
     *
     * ```
     * room.events.collect { event ->
     *     if (event is RoomEvent.Disconnected && event.sessionId != room.sessionId) {
     *         return@collect // A newer session has started since.
     *     }
     *     // ...
     * }
     * ```
     */
    @Volatile
    var sessionId: Long = 0L
        private set

    init {
        engine.listener = this

        // Register SDK-internal text-stream handlers for the RPC v2 transport. These reserve
        // the topics `lk.rpc_request` and `lk.rpc_response` from user-level handler registration.
        incomingDataStreamManager.registerTextStreamHandler(RPC_REQUEST_DATA_STREAM_TOPIC) { receiver, fromIdentity ->
            coroutineScope.launch {
                rpcServerManager.handleIncomingDataStream(receiver, fromIdentity)
            }
        }
        incomingDataStreamManager.registerTextStreamHandler(RPC_RESPONSE_DATA_STREAM_TOPIC) { receiver, fromIdentity ->
            coroutineScope.launch {
                rpcClientManager.handleIncomingDataStreamResponse(receiver, fromIdentity)
            }
        }

        // Wire each manager's clientProtocol lookup via the remote-participants store.
        val getRemoteClientProtocol: (Participant.Identity) -> Int = { id ->
            remoteParticipants[id]?.clientProtocol
                ?: ClientProtocolVersion.DEFAULT.value
        }
        rpcClientManager.getRemoteClientProtocol = getRemoteClientProtocol
        rpcServerManager.getRemoteClientProtocol = getRemoteClientProtocol
    }

    enum class State {
        CONNECTING,
        CONNECTED,
        DISCONNECTED,
        RECONNECTING,

        /**
         * Switching to a different room via [switchRoom]. Local media stays live;
         * the room transitions to [CONNECTED] once the new room is joined.
         */
        SWITCHING,
    }

    /**
     * @suppress
     */
    enum class SimulateScenario {
        SPEAKER_UPDATE,
        NODE_FAILURE,
        MIGRATION,
        SERVER_LEAVE,
        SERVER_LEAVE_FULL_RECONNECT,
    }

    @Serializable
    @JvmInline
    value class Sid(val sid: String)

    /**
     * The session id of the room.
     *
     * Note: the sid may not be populated immediately upon [connect],
     * so using the suspend function [getSid] or listening to the flow
     * `room::sid.flow` is highly advised.
     */
    @FlowObservable
    @get:FlowObservable
    var sid: Sid? by flowDelegate(null)
        private set

    /**
     * Gets the sid of the room.
     *
     * If the sid is not yet available, will suspend until received.
     */
    suspend fun getSid(): Sid {
        return this@Room::sid.flow
            .filterNotNull()
            .first()
    }

    @FlowObservable
    @get:FlowObservable
    var name: String? by flowDelegate(null)
        private set

    @FlowObservable
    @get:FlowObservable
    var state: State by flowDelegate(State.DISCONNECTED) { new, old ->
        if (new != old) {
            when (new) {
                State.CONNECTING -> {
                    startAudioSession()
                }

                State.DISCONNECTED -> {
                    if (!keepLocalMediaOnDisconnect) {
                        stopAudioSession()
                    }
                }

                else -> {}
            }
        }
    }
        private set

    private var audioSessionStarted = false

    internal fun startAudioSession() {
        if (audioSessionStarted) {
            return
        }
        audioSessionStarted = true
        audioHandler.start()
        communicationWorkaround.start()
    }

    private fun stopAudioSession() {
        if (!audioSessionStarted) {
            return
        }
        audioSessionStarted = false
        // The handler can be the app's own (LiveKitOverrides): one that fails must not keep the
        // rest of the audio session, the recorder included, running.
        runContained("stop the audio handler") { audioHandler.stop() }
        runContained("stop the communication workaround") { communicationWorkaround.stop() }
        recorderGate.requestStop()
    }

    @FlowObservable
    @get:FlowObservable
    var metadata: String? by flowDelegate(null)
        private set

    @FlowObservable
    @get:FlowObservable
    var isRecording: Boolean by flowDelegate(false)
        private set

    /**
     * Whether the room sends client quality metrics to the server. Once a second it reads stats
     * from both peer connections and sends what it finds (video freezes and pauses, audio
     * concealment, jitter buffer, publisher quality limitation) as a reliable data packet, and
     * nothing when it finds nothing. LiveKit Cloud uses them for analytics.
     *
     * The packets go over the reliable data channel, so they use its sequence numbers and resume
     * buffer. When the server makes the subscriber connection primary, sending one also brings up
     * the publisher connection, even if nothing is published.
     *
     * Collection starts when [connect] or [switchRoom] completes, if this is true then. It stops
     * before any connection is torn down: on [disconnect], when the server or the engine ends the
     * session, and while [switchRoom] or a full reconnect replaces the connection; both start it
     * again once reconnected. While collecting, the room reads this once a second: turning it off
     * stops collection within a second, and turning it on takes effect at the next [connect],
     * [switchRoom] or full reconnect.
     *
     * Defaults to true. Can also be set with [RoomOptions.enableMetrics]:
     * ```
     * val room = LiveKit.create(appContext, RoomOptions(enableMetrics = false))
     * ```
     */
    @Volatile
    var enableMetrics: Boolean = true

    /**
     *  end-to-end encryption manager
     */
    var e2eeManager: E2EEManager? = null

    /**
     * Automatically manage quality of subscribed video tracks, subscribe to the
     * an appropriate resolution based on the size of the video elements that tracks
     * are attached to.
     *
     * Also observes the visibility of attached tracks and pauses receiving data
     * if they are not visible.
     *
     * Defaults to false.
     */
    var adaptiveStream: Boolean = false

    /**
     * When true, locally created tracks (including the default camera/mic tracks),
     * their capture pipelines, and the audio session (audio focus/mode) are kept
     * alive when this room disconnects, so the next [connect] or [switchRoom] can
     * reuse them without reopening the camera or rebuilding the audio session.
     *
     * Intended for rapid back-to-back calls (e.g. 1:1 match flows) using a single
     * [Room] instance. While enabled, tracks provided by the app are treated as
     * caller-owned and are not disposed on disconnect. Note that after a
     * retained disconnect the SDK holds no publication referencing such a track —
     * its capturer keeps running — so the app must keep its own reference and
     * stop/dispose it when done. Only the default camera/mic tracks are tracked
     * across matches and released by [release].
     *
     * Retained media is released by [release], or by setting this back to false
     * before disconnecting.
     *
     * Defaults to false.
     */
    var keepLocalMediaOnDisconnect: Boolean = false
        set(value) {
            field = value
            localParticipant.retainLocalMediaOnCleanup = value
        }

    /**
     *  audio processing is enabled
     */
    var audioProcessorIsEnabled: Boolean = false

    /**
     * Dynamically pauses video layers that are not being consumed by any subscribers,
     * significantly reducing publishing CPU and bandwidth usage.
     *
     * Defaults to false.
     *
     * Will be enabled if SVC codecs (i.e. VP9/AV1) are used. Multi-codec simulcast
     * requires dynacast.
     */
    var dynacast: Boolean
        get() = localParticipant.dynacast
        set(value) {
            localParticipant.dynacast = value
        }

    /**
     * Options for end-to-end encryption. Must be setup prior to [connect].
     *
     * If null, e2ee will be disabled.
     */
    var e2eeOptions: E2EEOptions? = null

    /**
     * Default options to use when creating an audio track.
     */
    var audioTrackCaptureDefaults: LocalAudioTrackOptions by defaultsManager::audioTrackCaptureDefaults

    /**
     * Default options to use when publishing an audio track.
     */
    var audioTrackPublishDefaults: AudioTrackPublishDefaults by defaultsManager::audioTrackPublishDefaults

    /**
     * Default options to use when creating a video track.
     */
    var videoTrackCaptureDefaults: LocalVideoTrackOptions by defaultsManager::videoTrackCaptureDefaults

    /**
     * Default options to use when publishing a video track.
     */
    var videoTrackPublishDefaults: VideoTrackPublishDefaults by defaultsManager::videoTrackPublishDefaults

    /**
     * Default options to use when creating a screen share track.
     */
    var screenShareTrackCaptureDefaults: LocalVideoTrackOptions by defaultsManager::screenShareTrackCaptureDefaults

    /**
     * Default options to use when publishing a screen share track.
     */
    var screenShareTrackPublishDefaults: VideoTrackPublishDefaults by defaultsManager::screenShareTrackPublishDefaults

    /**
     * [ReconnectPolicy] to use when reconnecting to the server.
     */
    var reconnectPolicy: ReconnectPolicy by engine::reconnectPolicy

    val localParticipant: LocalParticipant = localParticipantFactory.create(dynacast = false).apply {
        internalListener = this@Room
    }

    /** Written only under the room's monitor (`synchronized(this)`), see [remoteParticipants]. */
    private var mutableRemoteParticipants by flowDelegate(emptyMap<Participant.Identity, RemoteParticipant>())

    /**
     * The remote participants in the room, by identity.
     *
     * Observable as a flow: `room::remoteParticipants.flow`. The room replaces this map while it
     * holds its own monitor, which orders participants joining and leaving. A collector that does not
     * dispatch, such as one on [kotlinx.coroutines.Dispatchers.Unconfined], runs inline inside that
     * update, on the thread that applies it and under that monitor. Such a collector must return
     * promptly: it must not block, and must not call [disconnect] or [release] synchronously. SDK
     * work that needs the monitor waits for it meanwhile, and a teardown may in turn wait for that
     * work. Collect on a dispatching dispatcher, such as [kotlinx.coroutines.Dispatchers.Main], or hand
     * the work off with `launch`.
     */
    @FlowObservable
    @get:FlowObservable
    val remoteParticipants: Map<Participant.Identity, RemoteParticipant>
        get() = mutableRemoteParticipants

    /**
     * A convenience getter for the audio handler as a [AudioSwitchHandler].
     *
     * Will return null if [audioHandler] is not a [AudioSwitchHandler].
     */
    val audioSwitchHandler: AudioSwitchHandler?
        get() = audioHandler as? AudioSwitchHandler

    val serverInfo: ServerInfo?
        get() = engine.serverInfo

    private val sidToIdentity = mutableMapOf<Participant.Sid, Participant.Identity>()

    private var mutableActiveSpeakers by flowDelegate(emptyList<Participant>())

    @FlowObservable
    @get:FlowObservable
    val activeSpeakers: List<Participant>
        get() = mutableActiveSpeakers

    @Volatile
    private var hasLostConnectivity: Boolean = false
    private var connectOptions: ConnectOptions = ConnectOptions()

    private var stateLock = Mutex()

    private var regionUrlProvider: RegionUrlProvider? = null
    private var regionUrl: String? = null

    private val transcriptionReceivedTimes = mutableMapOf<String, Long>()

    internal var isPrerecording by defaultsManager::isPrerecording

    private fun getCurrentRoomOptions(): RoomOptions =
        RoomOptions(
            adaptiveStream = adaptiveStream,
            dynacast = dynacast,
            e2eeOptions = e2eeOptions,
            audioTrackCaptureDefaults = audioTrackCaptureDefaults,
            videoTrackCaptureDefaults = videoTrackCaptureDefaults,
            audioTrackPublishDefaults = audioTrackPublishDefaults,
            videoTrackPublishDefaults = videoTrackPublishDefaults,
            screenShareTrackCaptureDefaults = screenShareTrackCaptureDefaults,
            screenShareTrackPublishDefaults = screenShareTrackPublishDefaults,
            enableMetrics = enableMetrics,
        )

    /**
     * prepareConnection should be called as soon as the page is loaded, in order
     * to speed up the connection attempt. This function will
     * - perform DNS resolution and pre-warm the DNS cache
     * - establish TLS connection and cache TLS keys
     *
     * With LiveKit Cloud, it will also determine the best edge data center for
     * the current client to connect to if a token is provided.
     */
    suspend fun prepareConnection(url: String, token: String? = null) {
        if (state != State.DISCONNECTED) {
            LKLog.i { "Room is not in disconnected state, ignoring prepareConnection call." }
            return
        }
        LKLog.d { "preparing connection to $url" }

        try {
            val urlActual = URI(url)
            if (urlActual.isLKCloud() && token != null) {
                val regionUrlProvider = regionUrlProviderFactory.create(urlActual, token)
                this.regionUrlProvider = regionUrlProvider

                val regionUrl = regionUrlProvider.getNextBestRegionUrl()
                // we will not replace the regionUrl if an attempt had already started
                // to avoid overriding regionUrl after a new connection attempt had started
                if (regionUrl != null && state == State.DISCONNECTED) {
                    this.regionUrl = regionUrl
                    connectionWarmer.fetch(regionUrl)
                    LKLog.d { "prepared connection to $regionUrl" }
                }
            } else {
                connectionWarmer.fetch(url)
            }
        } catch (e: Exception) {
            e.rethrowIfCancellationSignal()
            LKLog.e(e) { "Error while preparing connection:" }
        }
    }

    /**
     * Pre-warms the connection (DNS resolution + TLS session) to [url] regardless
     * of the current connection state. Unlike [prepareConnection], this works while
     * connected — e.g. to warm up the next room's server during a fast-match
     * session.
     */
    internal suspend fun warmConnection(url: String) {
        try {
            connectionWarmer.fetch(url)
        } catch (e: Exception) {
            e.rethrowIfCancellationSignal()
            LKLog.e(e) { "Error while warming connection to $url:" }
        }
    }

    /**
     * Connect to a LiveKit Room.
     *
     * When this throws once the attempt has begun, the attempt has been rolled back first: the room is
     * [State.DISCONNECTED] and [RoomEvent.Disconnected] has been posted, unless a newer [connect] or
     * [switchRoom] owns the room by then, and a server that had admitted this participant has been
     * sent a Leave. Cancelling the calling coroutine therefore suspends it until that rollback is
     * done. The [IllegalStateException] for a room that is not disconnected comes before anything
     * begins: nothing is rolled back and nothing is posted then.
     *
     * The reason that [RoomEvent.Disconnected] carries:
     * - [DisconnectReason.JOIN_FAILURE] when the connection failed or the calling coroutine was
     *   cancelled: a connect that fails, or whose caller is cancelled, reports JOIN_FAILURE.
     * - [DisconnectReason.CLIENT_INITIATED] when [disconnect] or [release] was called meanwhile.
     * - The server's or the engine's reason when they ended the session.
     *
     * When the server or the engine ends the session while this is still connecting, this throws a
     * [RoomException.ConnectException] that tells why. A session that ends while the tracks of
     * [ConnectOptions.audio] and [ConnectOptions.video] are being published can also let this return
     * first, followed by [RoomEvent.Disconnected]:
     * ```
     * try {
     *     room.connect(url, token)
     * } catch (e: RoomException.ConnectException) {
     *     when (e.reason) {
     *         DisconnectReason.DUPLICATE_IDENTITY, DisconnectReason.PARTICIPANT_REMOVED -> {} // Do not retry.
     *         else -> {} // Retrying may help.
     *     }
     * }
     * ```
     *
     * @param url
     * @param token
     * @param options
     *
     * @throws IllegalStateException when connect is attempted while the room is not disconnected.
     * @throws RoomException.ConnectException when the connection fails, including when the server or
     * the engine ends the session before connect returns; [RoomException.ConnectException.reason] then
     * tells why.
     * @throws CancellationException when the caller is cancelled, or [disconnect] or [release] is
     * called before connect returns.
     * @throws Exception when connection fails
     */
    @Throws(Exception::class)
    suspend fun connect(url: String, token: String, options: ConnectOptions = ConnectOptions()) = connectImpl(url, token, options)

    /**
     * The body of [connect]. Returns null, which keeps the `Nothing?` result type of [connect]: code
     * compiled against it casts the result.
     */
    private suspend fun connectImpl(url: String, token: String, options: ConnectOptions): Nothing? {
        if (state != State.DISCONNECTED) {
            throw IllegalStateException("Room.connect attempted while room is not disconnected!")
        }
        // Set once the attempt is published, so that a setup step failing after that rolls it back.
        var created: SessionJob? = null
        val attempt = try {
            stateLock.withLock {
                if (state != State.DISCONNECTED) {
                    throw IllegalStateException("Room.connect attempted while room is not disconnected!")
                }
                cancelAndJoinPreviousScope()
                clearLeftoverRemoteParticipants()

                // Before CONNECTING: whoever sees the new state also sees the new session.
                sessionId += 1
                val connectSessionId = sessionId
                connectOptions = options

                coroutineScope = sdkCoroutineScope("Room", defaultDispatcher)

                val roomOptions = getCurrentRoomOptions()
                // Started once the lock is released, but published before CONNECTING: a teardown that
                // sees CONNECTING cancels this attempt, never a previous one, before it can start.
                val newAttempt = SessionJob(
                    coroutineScope.launch(ioDispatcher + emptyCoroutineExceptionHandler, start = CoroutineStart.LAZY) {
                        runConnectAttempt(url, token, options, roomOptions, connectSessionId)
                    },
                    connectSessionId,
                )
                connectAttemptJob = newAttempt
                created = newAttempt
                state = State.CONNECTING

                // Setup local participant.
                localParticipant.reinitialize(options)
                setupLocalParticipantEventHandling()

                if (roomOptions.e2eeOptions != null) {
                    e2eeManager = e2EEManagerFactory.create(roomOptions.e2eeOptions.keyProvider).apply {
                        setup(this@Room) { event ->
                            coroutineScope.launch {
                                emitWhenConnected(event)
                            }
                        }
                    }
                    engine.e2EEManager = e2eeManager
                }
                newAttempt
            }
        } catch (e: Throwable) {
            // A setup step that failed once the room was CONNECTING, such as the app's audio handler.
            // The lock's own suspensions all come before the attempt is created.
            created?.let { rollBackConnect(it, DisconnectReason.JOIN_FAILURE, sendLeave = false) }
            throw e
        }
        return awaitConnectAttempt(attempt)
    }

    /**
     * Starts [attempt] and waits for it. When it does not complete, rolls the room back before this
     * throws.
     */
    private suspend fun awaitConnectAttempt(attempt: SessionJob): Nothing? {
        var failure: Throwable? = null
        attempt.job.invokeOnCompletion { failure = it }
        attempt.job.start()
        try {
            attempt.job.join()
        } catch (e: CancellationException) {
            // join() throws only when this caller is cancelled. A connect that does not complete
            // reports JOIN_FAILURE, whatever ended it on the caller's side.
            rollBackConnect(attempt, DisconnectReason.JOIN_FAILURE, sendLeave = true)
            throw e
        }
        val error = failure ?: return null
        val abort = error.findConnectAbort()
        rollBackConnect(
            attempt,
            reason = abort?.reason ?: DisconnectReason.JOIN_FAILURE,
            // A session the server or the engine ended needs no Leave.
            sendLeave = abort?.endedByEngine != true,
        )
        throw connectFailure(error, abort)
    }

    /**
     * The connection attempt of [connect]: joins the session, then publishes what [options] asks for.
     */
    private suspend fun CoroutineScope.runConnectAttempt(
        url: String,
        token: String,
        options: ConnectOptions,
        roomOptions: RoomOptions,
        connectSessionId: Long,
    ) {
        if (audioProcessingController is AuthedAudioProcessingController) {
            audioProcessingController.authenticate(url, token)
        }

        // Don't use URL equals.
        if (regionUrlProvider?.serverUrl.toString() != url) {
            regionUrl = null
            regionUrlProvider = null
        }

        val urlObj = URI(url)
        if (urlObj.isLKCloud()) {
            if (regionUrlProvider == null) {
                regionUrlProvider = regionUrlProviderFactory.create(urlObj, token)
            } else {
                regionUrlProvider?.token = token
            }

            // trigger the first fetch without waiting for a response
            // if initial connection fails, this will speed up picking regional url
            // on subsequent runs
            launch {
                try {
                    regionUrlProvider?.fetchRegionSettings()
                } catch (e: Exception) {
                    e.rethrowIfCancellationSignal()
                    LKLog.w(e) { "could not fetch region settings" }
                }
            }
        }

        var nextUrl: String? = regionUrl ?: url
        regionUrl = null

        while (nextUrl != null) {
            val connectUrl = nextUrl
            nextUrl = null
            try {
                engine.regionUrlProvider = regionUrlProvider
                engine.join(connectUrl, token, options, roomOptions, ownerSessionId = connectSessionId)
            } catch (e: Exception) {
                e.rethrowIfCancellationSignal()

                nextUrl = regionUrlProvider?.getNextBestRegionUrl()
                if (nextUrl != null) {
                    LKLog.d(e) { "Connection to $connectUrl failed, retrying with another region: $nextUrl" }
                } else {
                    throw e // rethrow since no more regions to try.
                }
            }
        }

        ensureActive()
        networkCallbackManager.registerCallback()
        // Audio and video publishes are independent; run them concurrently so
        // neither's signal round-trip delays the other. Each goes through
        // setMicrophoneEnabled/setCameraEnabled rather than publishing directly,
        // so it serializes on the per-source publish lock with any concurrent
        // enable calls from the app once the room state flips to CONNECTED.
        coroutineScope {
            if (options.audio) {
                launch {
                    var cancelPreconnect: (() -> Unit)? = null

                    if (audioTrackPublishDefaults.preconnect) {
                        cancelPreconnect = startPreconnectAudioJob(roomScope = this@Room.coroutineScope)
                    }
                    if (!localParticipant.setMicrophoneEnabled(true)) {
                        cancelPreconnect?.invoke()
                    }
                }
            }
            if (options.video) {
                launch {
                    localParticipant.setCameraEnabled(true)
                }
            }
        }

        startMetricsCollection()
    }

    /**
     * Rolls the room back from [attempt], which [connect] will not complete, and returns once that is
     * done, here or by a teardown already under way. Leaves the room alone when a newer [connect] or
     * [switchRoom] owns it by now.
     */
    private suspend fun rollBackConnect(attempt: SessionJob, reason: DisconnectReason, sendLeave: Boolean) {
        // Runs to the end for a cancelled caller, and blocks: off the caller's thread, often the main
        // thread.
        withContext(NonCancellable + ioDispatcher) {
            attempt.job.cancelAndJoin()
            handleDisconnect(reason, targetSessionId = attempt.sessionId, sendLeave = sendLeave)
            // handleDisconnect returns at once where it may not wait for a teardown another thread runs.
            // Waiting for the lock by suspending never holds up a thread that teardown needs.
            try {
                withDeadline(teardownWaitTimeout) {
                    stateLock.withLock { }
                }
            } catch (e: TimeoutException) {
                LKLog.w(e) { "The teardown after an abandoned connection attempt is taking long; returning anyway." }
            }
        }
    }

    /**
     * What [connect] throws for the attempt that ended with [error], which [abort] cancelled when set.
     */
    private suspend fun connectFailure(error: Throwable, abort: ConnectAbortedException?): Throwable = when {
        // `abort != null &&` rather than `abort?.endedByEngine == true`, so that the smart cast holds.
        abort != null && abort.endedByEngine -> {
            // A caller cancelled meanwhile gets its own cancellation, not a failure that fails its parent.
            currentCoroutineContext().ensureActive()
            RoomException.ConnectException("The session ended while connecting: ${abort.reason}", error, abort.reason)
        }
        // disconnect() or release(): a cancellation, as always. Any other failure: as it is.
        abort != null || error !is CancellationException -> error
        else -> {
            // Cancelled by nobody the caller knows of: never let that pass for its own cancellation.
            currentCoroutineContext().ensureActive()
            RoomException.ConnectException("The connection attempt was interrupted.", error)
        }
    }

    /**
     * Cancels the coroutines of the previous session and waits for them, for a bounded time. Runs
     * under [stateLock] while the room is [State.DISCONNECTED]. One that does not stop in time, such
     * as an app's RPC handler, is left behind rather than holding the lock, and with it every later
     * connect, disconnect and switch.
     */
    private suspend fun cancelAndJoinPreviousScope() {
        if (!::coroutineScope.isInitialized) {
            return
        }
        val job = coroutineScope.coroutineContext.job
        coroutineScope.cancel()
        try {
            withDeadline(PREVIOUS_SESSION_JOIN_TIMEOUT) {
                job.join()
            }
        } catch (e: TimeoutException) {
            LKLog.w(e) { "Work of the previous session did not stop in time; connecting anyway." }
        }
    }

    /**
     * Disconnect from the room.
     *
     * Blocks until the session's connection, remote participants and local publications have been
     * released, typically a few hundred milliseconds, so call it off the main thread. If another
     * thread is already tearing the session down (after the server ended it, for example), waits for
     * that teardown to finish, for up to 10 seconds, instead of returning at once. It does not wait
     * on the main thread, nor when called from a callback that the teardown itself runs.
     *
     * The events of the teardown, ending with [RoomEvent.Disconnected], are delivered asynchronously
     * and can arrive after this returns. See [events].
     */
    fun disconnect() {
        if (engine.holdsSessionLifecycleLock) {
            // App code that the engine runs inline while it closes the session, such as a publish
            // it aborts: that close reports the disconnect itself once it is done.
            logQuietly(LoggingLevel.DEBUG) { "Not disconnecting from inside an engine close; that close ends the session." }
            return
        }
        if (isTearingDownOrDisconnected()) {
            awaitTeardown()
            return
        }
        runContained("send leave") { engine.client.sendLeave() }
        // Untargeted: whatever session is current when the teardown gets the lock.
        handleDisconnect(DisconnectReason.CLIENT_INITIATED)
    }

    /** A connect or switch attempt, with the session it is for. */
    private class SessionJob(val job: Job, val sessionId: Long)

    /** A connection attempt's failure goes to [connect] alone, which rethrows it. */
    private val emptyCoroutineExceptionHandler = CoroutineExceptionHandler { _, _ -> }

    /** The latest switch attempt; replaced by the next switch. */
    @Volatile
    private var switchAttemptJob: SessionJob? = null

    /** The latest connect attempt. */
    @Volatile
    private var connectAttemptJob: SessionJob? = null

    /**
     * Guards [metricsJob]. A leaf: held only briefly, never across a join or a suspension, so that
     * the engine's [onTransportClosing] may take it under any other lock.
     */
    private val metricsLock = Any()

    /** Guarded by [metricsLock]. */
    private var metricsJob: Job? = null

    /** Whether the room's metrics collection is running. */
    @VisibleForTesting
    internal val isCollectingMetrics: Boolean
        get() = synchronized(metricsLock) { metricsJob?.isActive == true }

    /**
     * Starts metrics collection, unless [enableMetrics] is off, it is running already, or the engine
     * is closing: a teardown that stopped the collection must not see it come back.
     */
    private fun startMetricsCollection() {
        if (!enableMetrics) {
            return
        }
        synchronized(metricsLock) {
            if (metricsJob?.isActive == true || engine.isClosed) {
                return
            }
            metricsJob = coroutineScope.launch(CoroutineName("Room.metrics")) {
                collectMetrics(room = this@Room, rtcEngine = engine)
            }
        }
    }

    /**
     * Stops metrics collection and waits (bounded) for the collector to finish. Native stats
     * requests still in flight are waited for by the transports' drainStats before they are
     * disposed.
     *
     * Takes no Room lock, so it may run under [stateLock] or on an engine thread; concurrent callers
     * all wait for the same collector.
     */
    private suspend fun stopMetricsCollection() {
        val job = synchronized(metricsLock) { metricsJob } ?: return
        job.cancel()
        try {
            withDeadline(1.seconds) {
                job.join()
            }
        } catch (e: TimeoutException) {
            logQuietly(LoggingLevel.WARN, e) { "Timed out waiting for metrics collection to stop." }
        }
        synchronized(metricsLock) {
            if (metricsJob === job) {
                metricsJob = null
            }
        }
    }

    /**
     * Serializes switch attempt bodies: an aborted attempt fully unwinds its engine
     * teardown before the replacing attempt touches the engine.
     */
    private val switchMutex = Mutex()

    @Volatile
    private var pendingSwitch = false

    /**
     * Switches this room over to a different room without tearing down local media
     * or the audio session.
     *
     * The current room's transport (signal connection and peer connections) is torn
     * down and a fresh connection is made to the new room; locally published tracks
     * are republished automatically without stopping their capture pipelines, so
     * the camera never blinks. As with reconnection, publications that are muted at
     * the time of the switch are not carried over; they are republished on unmute.
     * Unlike [disconnect] + [connect], the room never enters [State.DISCONNECTED]
     * and no [RoomEvent.Disconnected] is emitted.
     *
     * Best used together with [keepLocalMediaOnDisconnect] for rapid back-to-back
     * 1:1 call flows.
     *
     * Callable from [State.CONNECTED], [State.RECONNECTING] and [State.SWITCHING];
     * returns a failure [Result] if the room is disconnected (use [connect] instead)
     * or if the initial [connect] is still in progress. Calling this while a
     * previous switch is still in flight aborts the previous switch and starts the
     * new one.
     *
     * If the switch fails, the room disconnects (with
     * [RoomEvent.Disconnected] and reason [DisconnectReason.JOIN_FAILURE]); local
     * media survives per [keepLocalMediaOnDisconnect] and a fresh [connect] may be
     * attempted.
     *
     * Event order: [RoomEvent.RoomSwitching], then [RoomEvent.ParticipantDisconnected]
     * for each old remote participant, then [RoomEvent.RoomSwitched] once connected,
     * followed by the new room's participant and track events.
     *
     * @param url url to connect to
     * @param token token for the new room
     * @param options connect options for the new room, or the current options if null
     */
    suspend fun switchRoom(
        url: String,
        token: String,
        options: ConnectOptions? = null,
    ): Result<Unit> {
        val job: Deferred<Unit>
        stateLock.withLock {
            when (state) {
                State.DISCONNECTED ->
                    return Result.failure(IllegalStateException("Room.switchRoom attempted while disconnected, use connect() instead."))

                State.CONNECTING ->
                    return Result.failure(IllegalStateException("Room.switchRoom attempted while the initial connect is still in progress."))

                else -> {}
            }
            // Abort any in-flight switch. The switchMutex inside the impl guarantees
            // the aborted attempt fully unwinds before the new one proceeds.
            switchAttemptJob?.job?.cancel()
            options?.let { connectOptions = it }
            // Before SWITCHING, so RoomSwitching and everything after belong to the new session.
            sessionId += 1
            val switchSessionId = sessionId
            // Started once the lock is released, but published before SWITCHING: a teardown that sees
            // SWITCHING cancels this switch, never a previous one, before it can start.
            job = coroutineScope.async(ioDispatcher, start = CoroutineStart.LAZY) {
                switchRoomImpl(url, token, coroutineContext.job, switchSessionId)
            }
            switchAttemptJob = SessionJob(job, switchSessionId)
            state = State.SWITCHING
            pendingSwitch = true
            eventBus.postEvent(RoomEvent.RoomSwitching(this), coroutineScope)
        }

        job.start()
        return try {
            job.await()
            Result.success(Unit)
        } catch (e: CancellationException) {
            currentCoroutineContext().ensureActive()
            Result.failure(CancellationException("Switch was aborted by a newer switch or disconnect.", e))
        } catch (e: Exception) {
            Result.failure(e)
        }
    }

    private suspend fun switchRoomImpl(url: String, token: String, myJob: Job, switchSessionId: Long) {
        switchMutex.withLock {
            try {
                localParticipant.prepareForFullReconnect()
                resetRoomStateForSwitch()

                val roomOptions = getCurrentRoomOptions()
                if (roomOptions.e2eeOptions != null) {
                    e2eeManager = e2EEManagerFactory.create(roomOptions.e2eeOptions.keyProvider).apply {
                        setup(this@Room) { event ->
                            coroutineScope.launch {
                                emitWhenConnected(event)
                            }
                        }
                    }
                    engine.e2EEManager = e2eeManager
                }

                stopMetricsCollection()
                engine.switchSession(url, token, connectOptions, roomOptions, ownerSessionId = switchSessionId)
                localParticipant.republishTracks()
                startMetricsCollection()
            } catch (e: Exception) {
                e.rethrowIfCancellationSignal()
                // Recovery must happen here in the switch job itself: the caller may
                // have gone away. Guarded so a switch that was replaced can never
                // tear down its successor. The new room may have admitted this
                // participant already: it is told that the participant leaves.
                handleDisconnect(
                    DisconnectReason.JOIN_FAILURE,
                    targetSessionId = switchSessionId,
                    expectedSwitchJob = myJob,
                    sendLeave = true,
                )
                throw e
            }
        }
    }

    /**
     * Copies all the options to the Room object.
     *
     * Any null values in [options] will not overwrite existing values.
     * To clear existing values on the Room object, explicitly set the value
     * directly instead of using this method.
     */
    fun setRoomOptions(options: RoomOptions) {
        options.audioTrackCaptureDefaults?.let {
            audioTrackCaptureDefaults = it
        }
        options.videoTrackCaptureDefaults?.let {
            videoTrackCaptureDefaults = it
        }

        options.audioTrackPublishDefaults?.let {
            audioTrackPublishDefaults = it
        }
        options.videoTrackPublishDefaults?.let {
            videoTrackPublishDefaults = it
        }
        options.screenShareTrackCaptureDefaults?.let {
            screenShareTrackCaptureDefaults = it
        }
        options.screenShareTrackPublishDefaults?.let {
            screenShareTrackPublishDefaults = it
        }
        options.reconnectPolicy?.let {
            reconnectPolicy = it
        }
        options.enableMetrics?.let {
            enableMetrics = it
        }
        adaptiveStream = options.adaptiveStream
        dynacast = options.dynacast
        e2eeOptions = options.e2eeOptions
    }

    /**
     * Release all resources held by this object.
     *
     * Once called, this room object must not be used to connect to a server and a new one
     * must be created.
     *
     * Disconnects first, like [disconnect]. The peer connection factory, the audio module and the
     * other shared resources are released only after that teardown has finished. When this cannot
     * wait for it (on the main thread, from within the teardown, or after 10 seconds), it returns
     * and they are released as soon as the teardown completes.
     *
     * When the teardown could not release the session's peer connections, an ERROR is logged and
     * these shared resources are kept for good, the microphone recorder included, which keeps
     * running if it was: those connections may still use them, and releasing them anyway could
     * crash the app.
     */
    fun release() {
        keepLocalMediaOnDisconnect = false
        if (engine.holdsSessionLifecycleLock) {
            // App code that the engine runs inline while it closes the session: the teardown that
            // follows that close releases the room once it has finished.
            logQuietly(LoggingLevel.WARN) { "Room.release() from inside an engine close; releasing once the room has disconnected." }
            releaseRequested.set(true)
            activeTeardown?.takeUnless { it.isDone }?.runWhenDone(::releaseResources)
            return
        }
        disconnect()
        val teardown = activeTeardown
        if (teardown != null && !teardown.isDone) {
            // Called from inside the teardown, on the main thread, or the teardown is taking too
            // long: the factory and the audio module must outlive the peer connections it is
            // still closing.
            logQuietly(LoggingLevel.WARN) { "Room.release() during a disconnect that is still running; releasing once it has finished." }
            teardown.runWhenDone(::releaseResources)
        } else {
            releaseResources()
        }
    }

    /** Set by a [release] that could not run its teardown; the next teardown releases the room. */
    private val releaseRequested = AtomicBoolean(false)

    private val resourcesReleased = AtomicBoolean(false)

    /**
     * The shared resources part of [release]. Runs once: a deferred release and a waiting one can
     * otherwise run it at the same time.
     */
    private fun releaseResources() {
        if (!resourcesReleased.compareAndSet(false, true)) {
            return
        }
        // A session still open by now (a connection attempt that completed after its teardown)
        // goes down before the local tracks it may still send, and its server is told.
        runContained("close the engine") { engine.close(sendLeave = true) }
        // An earlier disconnect that retained local media leaves tracks and the
        // audio session alive. Disposal is idempotent, so always run it rather
        // than branching on a state snapshot that may race a concurrent
        // connect/disconnect.
        runContained("dispose the local participant") { localParticipant.dispose() }
        runContained("stop the audio session") { stopAudioSession() }
        if (engine.hasLiveTransport) {
            // Peer connections that could not be released may still record and use the factory:
            // leaking both beats freeing them under live connections.
            logQuietly(LoggingLevel.ERROR) { "Room.release(): peer connections are still up; keeping the recorder and the peer connection factory." }
            return
        }
        // The recording thread calls into the native audio module; it must be gone before the
        // module and the peer connection factory are released below.
        runContained("shut down the recorder") { recorderGate.shutdown() }
        runContained("release shared resources") { closeableManager.close() }
    }

    /**
     * @suppress
     */
    override fun onJoinResponse(response: LivekitRtc.JoinResponse) {
        LKLog.i { "Connected to server, server version: ${response.serverVersion}, client version: ${Version.CLIENT_VERSION}" }
        // The session this join is for. One that has ended meanwhile (torn down, or replaced by
        // a newer connect or switch) must leave the room's state alone.
        val joinSessionId = sessionId

        if (isCurrentSession(joinSessionId)) {
            applyJoinedRoomInfo(response)
        }

        if (!response.hasParticipant()) {
            throw RoomException.ConnectException("server didn't return a local participant")
        }

        localParticipant.updateFromInfo(response.participant)
        localParticipant.setEnabledPublishCodecs(response.enabledPublishCodecsList)

        if (response.otherParticipantsList.isNotEmpty()) {
            response.otherParticipantsList.forEach { info ->
                getOrCreateRemoteParticipant(Participant.Identity(info.identity), info, joinSessionId)
            }
        }
    }

    private fun applyJoinedRoomInfo(response: LivekitRtc.JoinResponse) {
        if (response.room.sid != null) {
            sid = Sid(response.room.sid)
        } else {
            sid = null
        }
        name = response.room.name
        metadata = response.room.metadata

        // Read once: a teardown on another thread may clear it meanwhile.
        val e2eeManager = e2eeManager
        if (e2eeManager != null && !response.sifTrailer.isEmpty) {
            e2eeManager.keyProvider().setSifTrailer(response.sifTrailer.toByteArray())
        }

        if (response.room.activeRecording != isRecording) {
            isRecording = response.room.activeRecording
            eventBus.postEvent(RoomEvent.RecordingStatusChanged(this, isRecording), coroutineScope)
        }
    }

    private fun setupLocalParticipantEventHandling() {
        coroutineScope.launch {
            localParticipant.events.collect {
                when (it) {
                    is ParticipantEvent.TrackPublished -> emitWhenConnected(
                        RoomEvent.TrackPublished(
                            room = this@Room,
                            publication = it.publication,
                            participant = it.participant,
                        ),
                    )

                    is ParticipantEvent.LocalTrackPublicationFailed -> emitWhenConnected(
                        RoomEvent.TrackPublicationFailed(
                            room = this@Room,
                            track = it.track,
                            participant = it.participant,
                            e = it.e,
                        ),
                    )

                    is ParticipantEvent.TrackUnpublished -> emitWhenConnected(
                        RoomEvent.TrackUnpublished(
                            room = this@Room,
                            publication = it.publication,
                            participant = it.participant,
                        ),
                    )

                    is ParticipantEvent.ParticipantPermissionsChanged -> emitWhenConnected(
                        RoomEvent.ParticipantPermissionsChanged(
                            room = this@Room,
                            participant = it.participant,
                            newPermissions = it.newPermissions,
                            oldPermissions = it.oldPermissions,
                        ),
                    )

                    is ParticipantEvent.MetadataChanged -> {
                        emitWhenConnected(
                            RoomEvent.ParticipantMetadataChanged(
                                this@Room,
                                it.participant,
                                it.prevMetadata,
                            ),
                        )
                    }

                    is ParticipantEvent.AttributesChanged -> {
                        emitWhenConnected(
                            RoomEvent.ParticipantAttributesChanged(
                                this@Room,
                                it.participant,
                                it.changedAttributes,
                                it.oldAttributes,
                            ),
                        )
                    }

                    is ParticipantEvent.NameChanged -> {
                        emitWhenConnected(
                            RoomEvent.ParticipantNameChanged(
                                this@Room,
                                it.participant,
                                it.name,
                            ),
                        )
                    }

                    is ParticipantEvent.StateChanged -> {
                        RoomEvent.ParticipantStateChanged(
                            this@Room,
                            it.participant,
                            it.newState,
                            it.oldState,
                        )
                    }

                    else -> {
                        // do nothing
                    }
                }
            }
        }
    }

    private fun handleParticipantDisconnect(identity: Participant.Identity) {
        // One read-remove under the monitor that getOrCreateRemoteParticipant holds too, before any
        // unpublishing: of two removals of one participant only one goes on, and a participant
        // created meanwhile is kept. The monitor is never held across the RTC hops below.
        val removedParticipant = synchronized(this) {
            val participants = mutableRemoteParticipants
            val removed = participants[identity] ?: return
            mutableRemoteParticipants = participants - identity
            removed
        }
        removedParticipant.onRemovedFromRoom()
        removedParticipant.trackPublications.values.toList().forEach { publication ->
            removedParticipant.unpublishTrack(publication.sid, true)
        }

        eventBus.postEvent(RoomEvent.ParticipantDisconnected(this, removedParticipant), coroutineScope)
        removedParticipant.roomEventsJob?.cancel()

        localParticipant.handleParticipantDisconnect(identity)
    }

    /**
     * Drops remote participants that a previous session left behind, without events: the scope
     * they would be posted on is already cancelled. A backstop, run by [connect] under [stateLock]:
     * the teardown removes every participant, and refuses to create one once the room is
     * [State.DISCONNECTED].
     */
    private fun clearLeftoverRemoteParticipants() {
        val leftovers = synchronized(this) {
            // Nothing in either can belong to the session about to start.
            sidToIdentity.clear()
            mutableRemoteParticipants.values.toList().also {
                mutableRemoteParticipants = emptyMap()
            }
        }
        if (leftovers.isEmpty()) {
            return
        }
        LKLog.w { "Dropping ${leftovers.size} remote participant(s) left over from the previous session." }
        leftovers.forEach { participant ->
            participant.onRemovedFromRoom()
            participant.roomEventsJob?.cancel()
        }
    }

    fun getParticipantBySid(sid: String): Participant? {
        return getParticipantBySid(Participant.Sid(sid))
    }

    fun getParticipantBySid(sid: Participant.Sid): Participant? {
        if (sid == localParticipant.sid) {
            return localParticipant
        } else {
            return remoteParticipants[sidToIdentity[sid]]
        }
    }

    fun getParticipantByIdentity(identity: String): Participant? {
        return getParticipantByIdentity(Participant.Identity(identity))
    }

    fun getParticipantByIdentity(identity: Participant.Identity): Participant? {
        if (identity == localParticipant.identity) {
            return localParticipant
        } else {
            return remoteParticipants[identity]
        }
    }

    /**
     * @param expectedSessionId the session the caller is acting for, read when its callback began.
     * @return null once that session has ended. The teardown writes [State.DISCONNECTED], then
     * removes every participant it finds under this monitor, so a participant created afterwards
     * would outlive the session; and one created for an older session after the next began would
     * show up in the wrong session.
     */
    @Synchronized
    private fun getOrCreateRemoteParticipant(
        identity: Participant.Identity,
        info: LivekitModels.ParticipantInfo,
        expectedSessionId: Long,
    ): RemoteParticipant? {
        if (!isCurrentSession(expectedSessionId)) {
            LKLog.d { "Ignoring participant ${identity.value}: its session has ended." }
            return null
        }
        var participant = remoteParticipants[identity]
        if (participant != null) {
            return participant
        }

        participant = remoteParticipantFactory.create(info)
        // Before updateFromInfo posts the participant's first events, which carry it.
        participant.sessionId = expectedSessionId
        participant.internalListener = this

        participant.roomEventsJob = coroutineScope.launch {
            participant.events.collect {
                when (it) {
                    is ParticipantEvent.TrackPublished -> {
                        if (state == State.CONNECTED) {
                            eventBus.postEvent(
                                RoomEvent.TrackPublished(
                                    room = this@Room,
                                    publication = it.publication,
                                    participant = it.participant,
                                ),
                            )
                        }
                    }

                    is ParticipantEvent.TrackStreamStateChanged -> eventBus.postEvent(
                        RoomEvent.TrackStreamStateChanged(
                            this@Room,
                            it.trackPublication,
                            it.streamState,
                        ),
                    )

                    is ParticipantEvent.TrackSubscriptionPermissionChanged -> eventBus.postEvent(
                        RoomEvent.TrackSubscriptionPermissionChanged(
                            this@Room,
                            it.participant,
                            it.trackPublication,
                            it.subscriptionAllowed,
                        ),
                    )

                    is ParticipantEvent.MetadataChanged -> {
                        emitWhenConnected(
                            RoomEvent.ParticipantMetadataChanged(
                                this@Room,
                                it.participant,
                                it.prevMetadata,
                            ),
                        )
                    }

                    is ParticipantEvent.AttributesChanged -> {
                        emitWhenConnected(
                            RoomEvent.ParticipantAttributesChanged(
                                this@Room,
                                it.participant,
                                it.changedAttributes,
                                it.oldAttributes,
                            ),
                        )
                    }

                    is ParticipantEvent.NameChanged -> {
                        emitWhenConnected(
                            RoomEvent.ParticipantNameChanged(
                                this@Room,
                                it.participant,
                                it.name,
                            ),
                        )
                    }

                    is ParticipantEvent.ParticipantPermissionsChanged -> eventBus.postEvent(
                        RoomEvent.ParticipantPermissionsChanged(
                            room = this@Room,
                            participant = it.participant,
                            newPermissions = it.newPermissions,
                            oldPermissions = it.oldPermissions,
                        ),
                    )

                    is ParticipantEvent.StateChanged -> {
                        eventBus.postEvent(
                            RoomEvent.ParticipantStateChanged(
                                room = this@Room,
                                participant = it.participant,
                                newState = it.newState,
                                oldState = it.oldState,
                            ),
                        )
                    }

                    else -> {
                        // do nothing
                    }
                }
            }
        }

        participant.updateFromInfo(info)

        val newRemoteParticipants = mutableRemoteParticipants.toMutableMap()
        newRemoteParticipants[identity] = participant
        mutableRemoteParticipants = newRemoteParticipants
        sidToIdentity[participant.sid] = identity

        return participant
    }

    private fun handleActiveSpeakersUpdate(speakerInfos: List<LivekitModels.SpeakerInfo>) {
        val speakers = mutableListOf<Participant>()
        val seenSids = mutableSetOf<Participant.Sid>()
        val localParticipant = localParticipant
        speakerInfos.forEach { speakerInfo ->
            val speakerSid = Participant.Sid(speakerInfo.sid)
            seenSids.add(speakerSid)

            val participant = getParticipantBySid(speakerSid) ?: return@forEach
            participant.audioLevel = speakerInfo.level
            participant.isSpeaking = true
            speakers.add(participant)
        }

        if (!seenSids.contains(localParticipant.sid)) {
            localParticipant.audioLevel = 0.0f
            localParticipant.isSpeaking = false
        }
        remoteParticipants.values
            .filterNot { seenSids.contains(it.sid) }
            .forEach {
                it.audioLevel = 0.0f
                it.isSpeaking = false
            }

        mutableActiveSpeakers = speakers.toList()
        eventBus.postEvent(RoomEvent.ActiveSpeakersChanged(this, mutableActiveSpeakers), coroutineScope)
    }

    private fun handleSpeakersChanged(speakerInfos: List<LivekitModels.SpeakerInfo>) {
        val updatedSpeakers = mutableMapOf<Participant.Sid, Participant>()
        activeSpeakers.forEach { participant ->
            updatedSpeakers[participant.sid] = participant
        }

        speakerInfos.forEach { speaker ->
            val speakerSid = Participant.Sid(speaker.sid)
            val participant = getParticipantBySid(speakerSid) ?: return@forEach

            participant.audioLevel = speaker.level
            participant.isSpeaking = speaker.active

            if (speaker.active) {
                updatedSpeakers[speakerSid] = participant
            } else {
                updatedSpeakers.remove(speakerSid)
            }
        }

        val updatedSpeakersList = updatedSpeakers.values.toList()
            .sortedBy { it.audioLevel }

        mutableActiveSpeakers = updatedSpeakersList.toList()
        eventBus.postEvent(RoomEvent.ActiveSpeakersChanged(this, mutableActiveSpeakers), coroutineScope)
    }

    private fun reconnect() {
        if (state == State.RECONNECTING || state == State.SWITCHING) {
            return
        }
        engine.reconnect()
    }

    /**
     * Tears down session [targetSessionId], or the current one when null, and returns once it is
     * gone: at once when another call already tore it down, after [awaitTeardown] when another
     * thread is still tearing it down. Never throws.
     *
     * @param expectedSwitchJob set by a switch attempt ending in failure, which must not tear down
     * the room once a newer switch replaced it.
     * @param endedByEngine the server or the engine ended the session: a [connect] still in progress
     * fails with [reason] instead of ending as a cancellation.
     * @param sendLeave tells the server, when the engine closes the session, that this participant
     * leaves: for a session it may have admitted that nobody has told yet.
     */
    private fun handleDisconnect(
        reason: DisconnectReason,
        targetSessionId: Long? = null,
        expectedSwitchJob: Job? = null,
        endedByEngine: Boolean = false,
        sendLeave: Boolean = false,
    ) {
        if (engine.holdsSessionLifecycleLock) {
            // App code that the engine runs inline while it closes the session: that close reports
            // the disconnect itself once it is done, and a teardown here would wait for the lock.
            logQuietly(LoggingLevel.DEBUG) { "Not tearing down from inside an engine close; that close ends the session." }
            return
        }
        if (isTearingDownOrDisconnected() || isStale(targetSessionId)) {
            awaitTeardown(targetSessionId)
            return
        }
        // Held back until the teardown is done: with the flag set, every blocking step would throw
        // at once and leave the room half torn down.
        val wasInterrupted = Thread.interrupted()
        var interruptedMeanwhile = false
        try {
            runBlocking {
                tearDownWhenCurrent(reason, targetSessionId, expectedSwitchJob, endedByEngine, sendLeave)
            }
        } catch (e: InterruptedException) {
            interruptedMeanwhile = true
            logQuietly(LoggingLevel.ERROR, e) { "Interrupted while disconnecting." }
        } catch (e: Exception) {
            reportContainedFailure(TEARDOWN_FAILURE_SITE, e) { "Failed to disconnect." }
        } finally {
            if (wasInterrupted || interruptedMeanwhile) {
                Thread.currentThread().interrupt()
            }
        }
    }

    /**
     * Cancels and joins the attempts of the session to tear down, then tears it down if it is still
     * current. A connect or switch that started a newer attempt while this waited for [stateLock] has
     * that attempt cancelled and joined too, outside the lock, before anything is torn down.
     */
    private suspend fun tearDownWhenCurrent(
        reason: DisconnectReason,
        targetSessionId: Long?,
        expectedSwitchJob: Job?,
        endedByEngine: Boolean,
        sendLeave: Boolean,
    ) {
        var round = 1
        while (true) {
            if (expectedSwitchJob == null && !cancelAndJoinInFlight(reason, targetSessionId, endedByEngine)) {
                // The session went stale meanwhile: whoever replaced it owns the room.
                break
            }
            beforeTeardownLock?.invoke()
            val lastRound = round >= MAX_TEARDOWN_ROUNDS
            if (!tearDownIfCurrent(reason, targetSessionId, expectedSwitchJob, lastRound, sendLeave)) {
                break
            }
            round++
        }
    }

    /**
     * Cancels and joins the switch and connect attempts of [targetSessionId] (any, when null).
     * Never under [stateLock]: a caller that is resumed inline from an attempt's completion may
     * need that lock to unwind.
     *
     * A connect attempt is cancelled with a [ConnectAbortedException] for [reason], so that [connect]
     * rolls back with it and, when [endedByEngine], fails with it.
     *
     * @return false when [targetSessionId] has gone stale since the caller checked it: a newer
     * connect or switch owns the room, and there is nothing left to cancel or tear down.
     */
    private suspend fun cancelAndJoinInFlight(reason: DisconnectReason, targetSessionId: Long?, endedByEngine: Boolean): Boolean {
        // Abort any in-flight switch before tearing down, outside the state
        // lock: the aborted switch's own failure recovery re-enters here and
        // needs the lock to run to completion.
        //
        // Invariant: this join must never run on the switch job's own call
        // stack (self-join deadlock). Engine listener callbacks that lead
        // here (e.g. onEngineDisconnected) are dispatched from engine/signal
        // coroutines, never invoked synchronously from within switchSession;
        // preserve that when changing engine callback dispatch.
        switchAttemptJob?.takeIf { targetSessionId == null || it.sessionId == targetSessionId }?.job?.let {
            it.cancel()
            it.join()
        }
        if (isStale(targetSessionId)) {
            // A switch that replaced the session was not cancelled, and holds switchMutex for as long
            // as it runs: the wait below would last for all of it.
            return false
        }
        // A switch replaced by a newer one may still be tearing the old transport down under
        // switchMutex, with the engine marked closed: the engine close below would skip that
        // transport, and release() could free the factory under its peer connections. Every
        // switch body still holding the mutex was cancelled, by switchRoom or above. Bounded, for
        // app code that a switch body runs inline and that disconnects from there.
        try {
            withDeadline(teardownWaitTimeout) {
                switchMutex.withLock { }
            }
        } catch (e: TimeoutException) {
            logQuietly(LoggingLevel.WARN, e) { "A replaced switch is still tearing its connection down; disconnecting anyway." }
        }
        // Likewise for an initial connect still in flight. The engine only becomes
        // closable once its join has returned, so a join response landing after the
        // close below would otherwise build a live session on a disconnected room.
        // Same invariant as above: never reached from the connect job's own stack.
        connectAttemptJob?.takeIf { targetSessionId == null || it.sessionId == targetSessionId }?.job?.let {
            it.cancel(ConnectAbortedException(reason, endedByEngine))
            it.join()
        }
        return true
    }

    /**
     * Under [stateLock]: tears the session down if it is still the one to tear down.
     *
     * @return true to retry: an attempt of that session started while the caller waited for the
     * lock, and must be cancelled and joined outside the lock first. False once done, or when there
     * is nothing to tear down. After [lastRound], tears down regardless.
     */
    private suspend fun tearDownIfCurrent(
        reason: DisconnectReason,
        targetSessionId: Long?,
        expectedSwitchJob: Job?,
        lastRound: Boolean,
        sendLeave: Boolean,
    ): Boolean = stateLock.withLock {
        if (state == State.DISCONNECTED || isStale(targetSessionId)) {
            return@withLock false
        }
        if (expectedSwitchJob != null && switchAttemptJob?.job !== expectedSwitchJob) {
            // This switch was replaced; its successor owns the room now.
            return@withLock false
        }
        if (expectedSwitchJob == null && hasRunningAttempt(targetSessionId)) {
            if (!lastRound) {
                return@withLock true
            }
            logQuietly(LoggingLevel.WARN) { "Tearing down while a connection attempt is still running." }
        }
        // Runs to the end even if the waiting thread is interrupted meanwhile.
        withContext(NonCancellable) {
            tearDownLocked(reason, sendLeave)
        }
        false
    }

    private fun hasRunningAttempt(targetSessionId: Long?): Boolean =
        listOfNotNull(switchAttemptJob, connectAttemptJob).any {
            (targetSessionId == null || it.sessionId == targetSessionId) && !it.job.isCompleted
        }

    /**
     * The teardown itself, under [stateLock], on the thread of [handleDisconnect]'s runBlocking. Each
     * step is contained, so that one that fails cannot skip the ones after it.
     */
    private suspend fun tearDownLocked(reason: DisconnectReason, sendLeave: Boolean) {
        val teardown = Teardown(sessionId)
        // Published before DISCONNECTED: whoever sees that state also sees the teardown.
        activeTeardown = teardown
        try {
            runContained("unregister the network callback") { networkCallbackManager.unregisterCallback() }
            hasLostConnectivity = false
            pendingSwitch = false
            switchAttemptJob = null
            stopMetricsCollection()

            // The value is set before the delegate's side effects run, so a failing side effect
            // still leaves the room disconnected.
            runContained("publish the disconnected state") { state = State.DISCONNECTED }
            // The peer connections go down before the local tracks are unpublished, so
            // that cleanup does bookkeeping only. Unpublishing first would remove tracks
            // and stop transceivers on a live publisher, starting a renegotiation of a
            // connection that is disposed a moment later.
            runContained("release end-to-end encryption") { e2eeManager?.dispose() }
            e2eeManager = null
            runContained("clean up remote participants") { cleanupRemoteParticipantsAndRoomInfo() }
            runContained("fail pending RPCs") { localParticipant.failAllPendingRpcs() }
            runContained("close the engine") { engine.close(sendLeave = sendLeave) }
            restoreDisconnectedState()
            runContained("clean up local tracks") { localParticipant.cleanup() }
            runContained("dispose the local participant") { localParticipant.dispose() }
        } finally {
            // Before Disconnected: its collectors may release the room right away.
            teardown.finish()
            if (releaseRequested.getAndSet(false)) {
                releaseResources()
            }
        }

        // Ensure all observers see the disconnected before closing scope.
        eventBus.postEvent(RoomEvent.Disconnected(this@Room, null, reason), coroutineScope).join()
        coroutineScope.cancel()
    }

    /**
     * In [tearDownLocked], once the engine is closed: writes DISCONNECTED again when an engine
     * callback wrote over it. [onEngineConnected] and the other callbacks check the state and write
     * it without [stateLock], so one that checked just before the teardown wrote DISCONNECTED writes
     * just after it. By now none is left: the close flushed the transport callbacks queued on the
     * RTC thread, removed their listeners, and drained the reconnect job (for a bounded time).
     */
    private fun restoreDisconnectedState() {
        if (state == State.DISCONNECTED) {
            return
        }
        logQuietly(LoggingLevel.DEBUG) { "An engine callback wrote over the disconnected state during the teardown; restoring it." }
        runContained("publish the disconnected state") { state = State.DISCONNECTED }
    }

    /**
     * Runs one step of a teardown or release, so that a step that fails cannot skip the ones after
     * it. Not for suspending code.
     */
    private inline fun runContained(what: String, block: () -> Unit) {
        try {
            block()
        } catch (e: Exception) {
            reportContainedFailure(TEARDOWN_FAILURE_SITE, e) { "Failed to $what." }
        }
    }

    /**
     * One run of the teardown in [handleDisconnect]. Callers that find the room disconnected wait on
     * this rather than on [stateLock], which the next connect may take before they do.
     */
    private class Teardown(val sessionId: Long) {
        /** The teardown never leaves this thread: it runs in handleDisconnect's runBlocking. */
        val thread: Thread = Thread.currentThread()
        private val released = CountDownLatch(1)

        /** Guarded by this. */
        private val afterRelease = mutableListOf<() -> Unit>()

        /** Guarded by this. */
        private var finished = false

        val isDone: Boolean
            get() = released.count == 0L

        /**
         * @return false when the teardown did not finish within [timeout], or the wait was
         * interrupted (the interrupt is kept).
         */
        fun await(timeout: Duration): Boolean = try {
            released.await(timeout.inWholeMilliseconds, TimeUnit.MILLISECONDS)
        } catch (e: InterruptedException) {
            Thread.currentThread().interrupt()
            false
        }

        /** Runs [action] once the session's resources are released; at once if they already are. */
        fun runWhenDone(action: () -> Unit) {
            val runNow = synchronized(this) {
                if (!finished) {
                    afterRelease += action
                }
                finished
            }
            if (runNow) {
                action()
            }
        }

        fun finish() {
            val actions = synchronized(this) {
                finished = true
                afterRelease.toList().also { afterRelease.clear() }
            }
            // Waiters first, so that anything an action triggers sees the teardown done. The
            // actions contain their own failures.
            released.countDown()
            actions.forEach { it() }
        }
    }

    /** The latest teardown. Written under [stateLock]. */
    @Volatile
    private var activeTeardown: Teardown? = null

    /** How long [disconnect] and [release] wait for a teardown running on another thread. */
    @VisibleForTesting
    internal var teardownWaitTimeout: Duration = DEFAULT_TEARDOWN_WAIT_TIMEOUT

    /** Whether the calling thread is the main thread, which never waits for a teardown. */
    @VisibleForTesting
    internal var isMainThread: () -> Boolean = { Looper.myLooper() == Looper.getMainLooper() }

    /**
     * Test seam: runs in [handleDisconnect] after the attempts were cancelled and joined, right
     * before the teardown takes [stateLock].
     */
    @VisibleForTesting
    internal var beforeTeardownLock: (() -> Unit)? = null

    /**
     * Waits until a teardown that another thread is running has released its session, so that a
     * caller who finds the room [State.DISCONNECTED] does not go on while that is still under way.
     *
     * Never waits where that could deadlock or block the UI: on the teardown's own thread (callbacks
     * it runs inline reach here), on the RTC thread (which the teardown needs), on the main thread,
     * or inside an engine close (whose lock the teardown needs); and gives up after
     * [teardownWaitTimeout].
     *
     * @param targetSessionId wait only for the teardown of this session; for any when null.
     * @return true when no such teardown is running anymore.
     */
    private fun awaitTeardown(targetSessionId: Long? = null): Boolean {
        val teardown = activeTeardown ?: return true
        if (teardown.isDone || (targetSessionId != null && teardown.sessionId != targetSessionId)) {
            return true
        }
        if (!mayWaitHereFor(teardown)) {
            logQuietly(LoggingLevel.DEBUG) { "Not waiting on ${Thread.currentThread().name} for the disconnect running on ${teardown.thread.name}." }
            return false
        }
        if (!teardown.await(teardownWaitTimeout)) {
            logQuietly(LoggingLevel.WARN) { "The disconnect running on ${teardown.thread.name} did not finish within $teardownWaitTimeout." }
            return false
        }
        return true
    }

    /**
     * Whether the calling thread may block until [teardown] finishes: not on its own thread, nor on
     * the RTC thread, nor on the main thread, nor inside an engine close. See [awaitTeardown].
     */
    private fun mayWaitHereFor(teardown: Teardown): Boolean {
        val current = Thread.currentThread()
        if (teardown.thread === current || current.name.startsWith(RTC_EXECUTOR_THREADNAME_PREFIX)) {
            return false
        }
        return !isMainThread() && !engine.holdsSessionLifecycleLock
    }

    /** The room is disconnected, or a teardown that ends in that state is under way. */
    private fun isTearingDownOrDisconnected(): Boolean =
        state == State.DISCONNECTED || activeTeardown?.isDone == false

    /** Whether [targetSessionId] names a session other than the current one. */
    private fun isStale(targetSessionId: Long?): Boolean = targetSessionId != null && targetSessionId != sessionId

    /** Whether [expectedSessionId] is still the room's session, and has not begun its teardown. */
    private fun isCurrentSession(expectedSessionId: Long): Boolean =
        expectedSessionId == sessionId && state != State.DISCONNECTED

    /**
     * Clears per-room state (remote participants, room info, data streams) while
     * leaving the local participant's publications and tracks untouched.
     */
    private fun resetRoomStateForSwitch() {
        e2eeManager?.dispose()
        e2eeManager = null
        cleanupRemoteParticipantsAndRoomInfo()
        localParticipant.failAllPendingRpcs()
    }

    private fun cleanupRemoteParticipantsAndRoomInfo() {
        // Under the monitor that getOrCreateRemoteParticipant holds: a participant created before this
        // snapshot is removed below, and once the teardown has written DISCONNECTED, none is created
        // after it.
        val identities = synchronized(this) { mutableRemoteParticipants.keys.toList() }
        identities.forEach { identity -> handleParticipantDisconnect(identity) }

        sid = null
        metadata = null
        name = null
        isRecording = false
        sidToIdentity.clear()
        incomingDataStreamManager.clearOpenStreams()
        transcriptionReceivedTimes.clear()
    }

    private fun sendSyncState() {
        // Whether we're sending subscribed tracks or tracks to unsubscribe.
        val sendUnsub = connectOptions.autoSubscribe
        val participantTracksList = mutableListOf<LivekitModels.ParticipantTracks>()
        for (participant in remoteParticipants.values) {
            val builder = LivekitModels.ParticipantTracks.newBuilder()
            builder.participantSid = participant.sid.value
            for (trackPub in participant.trackPublications.values) {
                val remoteTrackPub = (trackPub as? RemoteTrackPublication) ?: continue

                // Use isDesired (subscription intent) instead of isSubscribed (actual state)
                // to avoid race condition during quick reconnect where tracks aren't attached yet.
                if (remoteTrackPub.isDesired != sendUnsub) {
                    builder.addTrackSids(remoteTrackPub.sid)
                }
            }

            if (builder.trackSidsCount > 0) {
                participantTracksList.add(builder.build())
            }
        }

        // backwards compatibility for protocol version < 6
        val trackSids = participantTracksList.map { it.trackSidsList }
            .flatten()

        val subscription = LivekitRtc.UpdateSubscription.newBuilder()
            .setSubscribe(!sendUnsub)
            .addAllParticipantTracks(participantTracksList)
            .addAllTrackSids(trackSids)
            .build()
        val publishedTracks = localParticipant.publishTracksInfo()
        engine.sendSyncState(subscription, publishedTracks)
    }

    /**
     * Sends a simulated scenario for the server to use.
     *
     * To be used for internal testing purposes only.
     * @suppress
     */
    fun sendSimulateScenario(scenario: LivekitRtc.SimulateScenario) {
        engine.client.sendSimulateScenario(scenario)
    }

    /**
     * Sends a simulated scenario for the server to use.
     *
     * To be used for internal testing purposes only.
     * @suppress
     */
    fun sendSimulateScenario(scenario: SimulateScenario) {
        val builder = LivekitRtc.SimulateScenario.newBuilder()
        when (scenario) {
            SimulateScenario.SPEAKER_UPDATE -> builder.speakerUpdate = 5
            SimulateScenario.NODE_FAILURE -> builder.nodeFailure = true
            SimulateScenario.MIGRATION -> builder.migration = true
            SimulateScenario.SERVER_LEAVE -> builder.serverLeave = true
            SimulateScenario.SERVER_LEAVE_FULL_RECONNECT -> builder.leaveRequestFullReconnect = true
        }
        sendSimulateScenario(builder.build())
    }

    /**
     * @suppress
     */
    @AssistedFactory
    interface Factory {
        fun create(context: Context): Room
    }

    // ------------------------------------- General Utility functions -------------------------------------//

    /**
     * Control muting/unmuting all audio output.
     *
     * Note: using this mute will only mute local audio output, and will still receive the data from
     * remote audio tracks. Consider turning off [ConnectOptions.autoSubscribe] and manually unsubscribing
     * if you need more fine-grained control over the data usage.
     **/
    fun setSpeakerMute(muted: Boolean) {
        audioDeviceModule.setSpeakerMute(muted)
    }

    /**
     * Control muting/unmuting the audio input.
     *
     * Note: using this mute will only zero the microphone audio data, and will still send data to
     * remote participants (although they will not hear anything). Consider using [TrackPublication.muted]
     * for more fine-grained control over the data usage.
     */
    fun setMicrophoneMute(muted: Boolean) {
        audioDeviceModule.setMicrophoneMute(muted)
    }

    // ------------------------------------- NetworkCallback -------------------------------------//
    private val networkCallbackManager = networkCallbackManagerFactory.invoke(
        object : NetworkCallback() {
            override fun onLost(network: Network) {
                // lost connection, flip to reconnecting
                hasLostConnectivity = true
            }

            override fun onAvailable(network: Network) {
                // only actually reconnect after connection is re-established
                if (!hasLostConnectivity) {
                    return
                }
                LKLog.i { "network connection available, reconnecting" }
                reconnect()
                hasLostConnectivity = false
            }
        },
    )

    // ----------------------------------- RpcManager ------------------------------------//
    override fun registerRpcMethod(method: String, handler: RpcHandler) {
        localParticipant.registerRpcMethod(method, handler)
    }

    override fun unregisterRpcMethod(method: String) {
        localParticipant.unregisterRpcMethod(method)
    }

    override suspend fun performRpc(destinationIdentity: Participant.Identity, method: String, payload: String, responseTimeout: Duration, maxRoundTripLatency: Duration): String {
        return localParticipant.performRpc(destinationIdentity, method, payload, responseTimeout, maxRoundTripLatency)
    }

    // ----------------------------------- RTCEngine.Listener ------------------------------------//

    /**
     * @suppress
     */
    override fun onEngineConnected() {
        // From a transport or a reconnect still unwinding after the teardown; no flow connects
        // a disconnected room through here.
        if (state == State.DISCONNECTED) {
            LKLog.d { "Engine connected after the room disconnected, ignoring." }
            return
        }
        state = State.CONNECTED
        if (pendingSwitch) {
            pendingSwitch = false
            eventBus.postEvent(RoomEvent.RoomSwitched(this), coroutineScope)
        } else {
            eventBus.postEvent(RoomEvent.Connected(this), coroutineScope)
        }
    }

    /**
     * @suppress
     */
    override fun onEngineReconnected() {
        if (state == State.DISCONNECTED) {
            LKLog.d { "Engine reconnected after the room disconnected, ignoring." }
            return
        }
        state = State.CONNECTED
        eventBus.postEvent(RoomEvent.Reconnected(this), coroutineScope)
    }

    /**
     * @suppress
     */
    override fun onEngineReconnecting() {
        if (state == State.DISCONNECTED) {
            LKLog.d { "Engine reconnecting after the room disconnected, ignoring." }
            return
        }
        state = State.RECONNECTING
        eventBus.postEvent(RoomEvent.Reconnecting(this), coroutineScope)
    }

    /**
     * @suppress
     */
    override fun onAddTrack(receiver: RtpReceiver, track: MediaStreamTrack, streams: Array<out MediaStream>) {
        if (streams.isEmpty()) {
            LKLog.i { "add track with empty streams?" }
            return
        }

        var (participantSid, streamId) = unpackStreamId(streams.first().id)
        var trackSid = track.id()

        if (streamId != null && streamId.startsWith("TR")) {
            trackSid = streamId
        }
        val participant = getParticipantBySid(participantSid) as? RemoteParticipant

        if (participant == null) {
            LKLog.e { "Tried to add a track for a participant that is not present. sid: $participantSid" }
            return
        }

        val statsGetter = engine.createStatsGetter(receiver)
        participant.addSubscribedMediaTrack(
            track,
            trackSid!!,
            autoManageVideo = adaptiveStream,
            statsGetter = statsGetter,
            receiver = receiver,
        )
    }

    /**
     * @suppress
     */
    override fun onUpdateParticipants(updates: List<LivekitModels.ParticipantInfo>) {
        // The session these updates are for. The signal connection of an ended session can still
        // deliver a few, and one stalled until the next session began must not add to that one.
        val updateSessionId = sessionId
        for (info in updates) {
            val participantSid = Participant.Sid(info.sid)
            // LiveKit server doesn't send identity info prior to version 1.5.2 in disconnect updates
            // so we try to map an empty identity to an already known sID manually

            @Suppress("NAME_SHADOWING") var info = info
            if (info.identity.isNullOrBlank()) {
                info = with(info.toBuilder()) {
                    identity = sidToIdentity[participantSid]?.value ?: ""
                    build()
                }
            }

            val participantIdentity = Participant.Identity(info.identity)

            if (localParticipant.identity == participantIdentity) {
                localParticipant.updateFromInfo(info)
                continue
            }

            val isNewParticipant = !remoteParticipants.contains(participantIdentity)

            if (info.state == LivekitModels.ParticipantInfo.State.DISCONNECTED) {
                handleParticipantDisconnect(participantIdentity)
            } else {
                val participant = getOrCreateRemoteParticipant(participantIdentity, info, updateSessionId) ?: continue
                if (isNewParticipant) {
                    eventBus.postEvent(RoomEvent.ParticipantConnected(this, participant), coroutineScope)
                } else {
                    participant.updateFromInfo(info)
                    synchronized(this) {
                        if (isCurrentSession(updateSessionId)) {
                            sidToIdentity[participantSid] = participantIdentity
                        }
                    }
                }
            }
        }
    }

    /**
     * @suppress
     */
    override fun onActiveSpeakersUpdate(speakers: List<LivekitModels.SpeakerInfo>) {
        handleActiveSpeakersUpdate(speakers)
    }

    /**
     * @suppress
     */
    override fun onRemoteMuteChanged(trackSid: String, muted: Boolean) {
        localParticipant.onRemoteMuteChanged(trackSid, muted)
    }

    /**
     * @suppress
     */
    override fun onRoomUpdate(update: LivekitModels.Room) {
        if (state == State.DISCONNECTED) {
            // From the signal connection of a session that has ended; its room info is cleared.
            LKLog.d { "Ignoring a room update: the room is disconnected." }
            return
        }
        if (update.sid != null) {
            sid = Sid(update.sid)
        }
        val oldMetadata = metadata
        metadata = update.metadata

        val oldIsRecording = isRecording
        isRecording = update.activeRecording

        if (oldMetadata != metadata) {
            eventBus.postEvent(RoomEvent.RoomMetadataChanged(this, metadata, oldMetadata), coroutineScope)
        }

        if (oldIsRecording != isRecording) {
            eventBus.postEvent(RoomEvent.RecordingStatusChanged(this, isRecording), coroutineScope)
        }
    }

    /**
     * @suppress
     */
    override fun onConnectionQuality(updates: List<LivekitRtc.ConnectionQualityInfo>) {
        updates.forEach { info ->
            val quality = ConnectionQuality.fromProto(info.quality)
            val participant = getParticipantBySid(info.participantSid) ?: return@forEach
            participant.connectionQuality = quality
            eventBus.postEvent(RoomEvent.ConnectionQualityChanged(this, participant, quality), coroutineScope)
        }
    }

    /**
     * @suppress
     */
    override fun onSpeakersChanged(speakers: List<LivekitModels.SpeakerInfo>) {
        handleSpeakersChanged(speakers)
    }

    /**
     * @suppress
     */
    override fun onUserPacket(packet: LivekitModels.UserPacket, kind: LivekitModels.DataPacket.Kind, encryptionType: LivekitModels.Encryption.Type) {
        val participant = getParticipantBySid(packet.participantSid) as? RemoteParticipant
        val data = packet.payload.toByteArray()
        val topic = if (packet.hasTopic()) {
            packet.topic
        } else {
            null
        }

        val event = RoomEvent.DataReceived(this, data, participant, topic, encryptionType)
        eventBus.postEvent(event, coroutineScope)
        participant?.onDataReceived(event)
    }

    /**
     * @suppress
     */
    override fun onDataStreamPacket(dp: LivekitModels.DataPacket, encryptionType: LivekitModels.Encryption.Type) {
        when (dp.valueCase) {
            LivekitModels.DataPacket.ValueCase.STREAM_HEADER -> {
                incomingDataStreamManager.handleStreamHeader(dp.streamHeader, Participant.Identity(dp.participantIdentity), encryptionType)
            }

            LivekitModels.DataPacket.ValueCase.STREAM_CHUNK -> {
                incomingDataStreamManager.handleDataChunk(dp.streamChunk, encryptionType)
            }

            LivekitModels.DataPacket.ValueCase.STREAM_TRAILER -> {
                incomingDataStreamManager.handleStreamTrailer(dp.streamTrailer, encryptionType)
            }

            // Ignore other cases.
            else -> {}
        }
    }

    /**
     * @suppress
     */
    override fun onTranscriptionReceived(transcription: LivekitModels.Transcription) {
        if (transcription.segmentsList.isEmpty()) {
            LKLog.d { "Received transcription segments are empty." }
            return
        }

        val participant = getParticipantByIdentity(transcription.transcribedParticipantIdentity)
        val publication = participant?.trackPublications?.get(transcription.trackId)
        val segments = transcription.segmentsList
            .map { it.toSDKType(firstReceivedTime = transcriptionReceivedTimes[it.id] ?: Date().time) }

        // Update receive times
        for (segment in segments) {
            if (segment.final) {
                transcriptionReceivedTimes.remove(segment.id)
            } else {
                transcriptionReceivedTimes[segment.id] = segment.firstReceivedTime
            }
        }

        val event = RoomEvent.TranscriptionReceived(
            room = this,
            transcriptionSegments = segments,
            participant = participant,
            publication = publication,
        )
        eventBus.tryPostEvent(event)
        participant?.onTranscriptionReceived(event)
        publication?.onTranscriptionReceived(event)
    }

    override fun onRpcPacketReceived(dp: LivekitModels.DataPacket) {
        localParticipant.handleDataPacket(dp)
    }

    /**
     * @suppress
     */
    override fun onStreamStateUpdate(streamStates: List<LivekitRtc.StreamStateInfo>) {
        for (streamState in streamStates) {
            val participant = getParticipantBySid(streamState.participantSid) ?: continue
            val track = participant.trackPublications[streamState.trackSid] ?: continue

            track.track?.streamState = Track.StreamState.fromProto(streamState.state)
        }
    }

    /**
     * @suppress
     */
    override fun onSubscribedQualityUpdate(subscribedQualityUpdate: LivekitRtc.SubscribedQualityUpdate) {
        localParticipant.handleSubscribedQualityUpdate(subscribedQualityUpdate)
    }

    /**
     * @suppress
     */
    override fun onSubscriptionPermissionUpdate(subscriptionPermissionUpdate: LivekitRtc.SubscriptionPermissionUpdate) {
        val participant = getParticipantBySid(subscriptionPermissionUpdate.participantSid) as? RemoteParticipant ?: return
        participant.onSubscriptionPermissionUpdate(subscriptionPermissionUpdate)
    }

    /**
     * @suppress
     */
    override fun onSubscriptionError(subscriptionResponse: LivekitRtc.SubscriptionResponse) {
        val participant = remoteParticipants.values
            .firstOrNull { it.trackPublications.containsKey(subscriptionResponse.trackSid) } as? RemoteParticipant
            ?: return
        participant.onSubscriptionError(subscriptionResponse)
    }

    /**
     * @suppress
     */
    override fun onEngineDisconnected(reason: DisconnectReason, sessionId: Long?) {
        LKLog.v { "engine did disconnect: $reason, session $sessionId" }
        // Targeted: a late report of an ended session must leave the next one alone.
        handleDisconnect(reason, targetSessionId = sessionId, endedByEngine = true)
    }

    /**
     * @suppress
     */
    override fun onFailToConnect(error: Throwable) {
        // scope will likely be closed already here, so force it out of scope.
        eventBus.tryPostEvent(RoomEvent.FailedToConnect(this, error))
    }

    /**
     * @suppress
     */
    override fun onSignalConnected(isResume: Boolean) {
        if (isResume) {
            // during resume reconnection, need to send sync state upon signal connection.
            sendSyncState()
        }
    }

    /**
     * @suppress
     */
    override fun onTransportClosing() {
        // Metrics read stats from the peer connections and send on their data channel. The engine
        // may call this with stateLock held on this thread: take metricsLock only.
        if (synchronized(metricsLock) { metricsJob } == null) {
            return
        }
        runBlocking { stopMetricsCollection() }
    }

    /**
     * @suppress
     */
    override fun onFullReconnecting() {
        // From a reconnect still unwinding after the teardown, which owns the local publications
        // and the participants now.
        if (state == State.DISCONNECTED) {
            LKLog.d { "Full reconnect after the room disconnected, ignoring." }
            return
        }
        localParticipant.prepareForFullReconnect()
        remoteParticipants.keys.toMutableSet() // copy keys to avoid concurrent modifications.
            .forEach { identity -> handleParticipantDisconnect(identity) }
    }

    /**
     * @suppress
     */
    override suspend fun onPostReconnect(isFullReconnect: Boolean) {
        if (isFullReconnect) {
            // Stopped by onTransportClosing before the old transport went down. Restarted first, so
            // that a republish that fails cannot leave metrics off for the rest of the session.
            startMetricsCollection()
            localParticipant.republishTracks()
        } else {
            val remoteParticipants = remoteParticipants.values.toList()
            for (participant in remoteParticipants) {
                val pubs = participant.trackPublications.values.toList()
                for (pub in pubs) {
                    val remotePub = pub as? RemoteTrackPublication ?: continue
                    if (remotePub.subscribed) {
                        remotePub.sendUpdateTrackSettings.invoke()
                    }
                }
            }
        }
    }

    /**
     * @suppress
     */
    override fun onLocalTrackSubscribed(response: LivekitRtc.TrackSubscribed) {
        val publication = localParticipant.trackPublications[response.trackSid] as? LocalTrackPublication

        if (publication == null) {
            LKLog.w { "Could not find local track publication for subscribed event " }
            return
        }

        coroutineScope.launch {
            emitWhenConnected(RoomEvent.LocalTrackSubscribed(this@Room, publication, this@Room.localParticipant))
        }
        this.localParticipant.onLocalTrackSubscribed(publication)
    }

    /**
     * @suppress
     */
    override fun onLocalTrackUnpublished(trackUnpublished: LivekitRtc.TrackUnpublishedResponse) {
        localParticipant.handleLocalTrackUnpublished(trackUnpublished)
    }

    // ------------------------------- ParticipantListener --------------------------------//
    /**
     * This is called for both Local and Remote participants
     * @suppress
     */
    override fun onMetadataChanged(participant: Participant, prevMetadata: String?) {
    }

    /** @suppress */
    override fun onTrackMuted(publication: TrackPublication, participant: Participant) {
        eventBus.postEvent(RoomEvent.TrackMuted(this, publication, participant), coroutineScope)
    }

    /** @suppress */
    override fun onTrackUnmuted(publication: TrackPublication, participant: Participant) {
        eventBus.postEvent(RoomEvent.TrackUnmuted(this, publication, participant), coroutineScope)
    }

    /**
     * @suppress
     */
    override fun onTrackUnpublished(publication: RemoteTrackPublication, participant: RemoteParticipant) {
        eventBus.postEvent(RoomEvent.TrackUnpublished(this, publication, participant), coroutineScope)
    }

    /**
     * @suppress
     */
    override fun onTrackPublished(publication: LocalTrackPublication, participant: LocalParticipant) {
        // Read once: a teardown on another thread may clear it meanwhile.
        e2eeManager?.addPublishedTrack(publication.track!!, publication, participant, this)
        eventBus.postEvent(RoomEvent.TrackPublished(this, publication, participant), coroutineScope)
    }

    /**
     * @suppress
     */
    override fun onTrackUnpublished(publication: LocalTrackPublication, participant: LocalParticipant) {
        e2eeManager?.removePublishedTrack(publication.track!!, publication, participant, this)
        eventBus.postEvent(RoomEvent.TrackUnpublished(this, publication, participant), coroutineScope)
    }

    /**
     * @suppress
     */
    override fun onTrackSubscribed(track: Track, publication: RemoteTrackPublication, participant: RemoteParticipant) {
        // Read once: a teardown on another thread may clear it meanwhile.
        e2eeManager?.addSubscribedTrack(track, publication, participant, this)
        eventBus.postEvent(RoomEvent.TrackSubscribed(this, track, publication, participant), coroutineScope)
    }

    /**
     * @suppress
     */
    override fun onTrackSubscriptionFailed(
        sid: String,
        exception: Exception,
        participant: RemoteParticipant,
    ) {
        eventBus.postEvent(RoomEvent.TrackSubscriptionFailed(this, sid, exception, participant), coroutineScope)
    }

    /**
     * @suppress
     */
    override fun onTrackUnsubscribed(
        track: Track,
        publication: RemoteTrackPublication,
        participant: RemoteParticipant,
    ) {
        e2eeManager?.removeSubscribedTrack(track, publication, participant, this)
        eventBus.postEvent(RoomEvent.TrackUnsubscribed(this, track, publication, participant), coroutineScope)
    }

    /**
     * Initialize a [SurfaceViewRenderer] for rendering a video from this room.
     */
    // TODO(@dl): can this be moved out of Room/SDK?
    fun initVideoRenderer(viewRenderer: SurfaceViewRenderer) {
        viewRenderer.init(eglBase.eglBaseContext, null)
        viewRenderer.setScalingType(RendererCommon.ScalingType.SCALE_ASPECT_FIT)
        viewRenderer.setEnableHardwareScaler(false)
    }

    /**
     * Initialize a [TextureViewRenderer] for rendering a video from this room.
     */
    // TODO(@dl): can this be moved out of Room/SDK?
    fun initVideoRenderer(viewRenderer: TextureViewRenderer) {
        viewRenderer.init(eglBase.eglBaseContext, null)
        viewRenderer.setScalingType(RendererCommon.ScalingType.SCALE_ASPECT_FIT)
        viewRenderer.setEnableHardwareScaler(false)
    }

    private suspend fun emitWhenConnected(event: RoomEvent) {
        if (state == State.CONNECTED) {
            eventBus.postEvent(event)
        }
    }

    /**
     * Get stats for the publisher peer connection.
     *
     * @see getSubscriberRTCStats
     * @see getFilteredStats
     */
    fun getPublisherRTCStats(callback: RTCStatsCollectorCallback) = engine.getPublisherRTCStats(callback)

    /**
     * Get stats for the subscriber peer connection.
     *
     * @see getPublisherRTCStats
     * @see getFilteredStats
     */
    fun getSubscriberRTCStats(callback: RTCStatsCollectorCallback) = engine.getSubscriberRTCStats(callback)

    // Debug options

    /**
     * @suppress
     */
    @VisibleForTesting
    fun setReconnectionType(reconnectType: ReconnectType) {
        engine.reconnectType = reconnectType
    }
}

sealed class RoomException(message: String? = null, cause: Throwable? = null) :
    Exception(message, cause) {
    /**
     * The room could not connect.
     *
     * @property reason why the server or the engine ended the session while [Room.connect] was still
     * in progress, when that is what failed it; null for any other failure.
     */
    class ConnectException internal constructor(
        message: String?,
        cause: Throwable?,
        val reason: DisconnectReason?,
    ) : RoomException(message, cause) {
        /**
         * A connection failure that has no [reason].
         */
        @JvmOverloads
        constructor(message: String? = null, cause: Throwable? = null) : this(message, cause, null)
    }
}

/**
 * Cancels a [Room.connect] attempt on behalf of a teardown that its caller did not start: [Room.disconnect]
 * or [Room.release], a server Leave, a reconnect that gave up, an internal failure. The attempt is rolled
 * back with [reason]. When the server or the engine ended the session ([endedByEngine]), connect fails
 * with that reason instead of ending as a cancellation.
 */
private class ConnectAbortedException(
    val reason: DisconnectReason,
    val endedByEngine: Boolean,
) : CancellationException("Connect aborted: $reason")

/** The [ConnectAbortedException] that this is, or that caused it. */
private fun Throwable.findConnectAbort(): ConnectAbortedException? =
    generateSequence(this) { it.cause }
        .take(MAX_CAUSE_DEPTH)
        .filterIsInstance<ConnectAbortedException>()
        .firstOrNull()

internal fun unpackStreamId(packed: String): Pair<String, String?> {
    val parts = packed.split('|')
    if (parts.size != 2) {
        return Pair(packed, null)
    }
    return Pair(parts[0], parts[1])
}

/** How long connect() waits for the coroutines of the previous session to stop. */
private val PREVIOUS_SESSION_JOIN_TIMEOUT = 1.seconds

/** How long disconnect() and release() wait for a teardown running on another thread. */
private val DEFAULT_TEARDOWN_WAIT_TIMEOUT = 10.seconds

/**
 * How often a teardown queued behind a new connect or switch cancels that attempt and tries again,
 * before it tears down regardless.
 */
private const val MAX_TEARDOWN_ROUNDS = 3

/** Where a teardown or release step that failed is reported. */
private const val TEARDOWN_FAILURE_SITE = "Room.teardown"

/** How far down a chain of causes to look for a [ConnectAbortedException]; guards against cycles. */
private const val MAX_CAUSE_DEPTH = 8
