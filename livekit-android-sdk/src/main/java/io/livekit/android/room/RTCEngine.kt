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

package io.livekit.android.room

import android.os.SystemClock
import androidx.annotation.CheckResult
import androidx.annotation.VisibleForTesting
import com.google.protobuf.ByteString
import com.google.protobuf.InvalidProtocolBufferException
import com.vdurmont.semver4j.Semver
import io.livekit.android.ConnectOptions
import io.livekit.android.RoomOptions
import io.livekit.android.audio.AudioRecorderGate
import io.livekit.android.coroutines.closeableSdkCoroutineScope
import io.livekit.android.coroutines.reportContainedFailure
import io.livekit.android.coroutines.sdkCoroutineScope
import io.livekit.android.dagger.InjectionNames
import io.livekit.android.e2ee.DataPacketCryptorManager
import io.livekit.android.e2ee.E2EEManager
import io.livekit.android.e2ee.EncryptedPacket
import io.livekit.android.events.DisconnectReason
import io.livekit.android.events.convert
import io.livekit.android.room.network.DefaultReconnectPolicy
import io.livekit.android.room.network.ReconnectContext
import io.livekit.android.room.network.ReconnectPolicy
import io.livekit.android.room.participant.Participant
import io.livekit.android.room.participant.ParticipantTrackPermission
import io.livekit.android.room.track.TrackException
import io.livekit.android.room.util.MediaConstraintKeys
import io.livekit.android.room.util.createAnswer
import io.livekit.android.room.util.setLocalDescription
import io.livekit.android.room.util.waitUntilConnected
import io.livekit.android.util.CloseableCoroutineScope
import io.livekit.android.util.Either
import io.livekit.android.util.FlowObservable
import io.livekit.android.util.LKLog
import io.livekit.android.util.TTLMap
import io.livekit.android.util.TimeoutException
import io.livekit.android.util.flow
import io.livekit.android.util.flowDelegate
import io.livekit.android.util.nullSafe
import io.livekit.android.util.rethrowIfCancellationSignal
import io.livekit.android.util.withCheckLock
import io.livekit.android.util.withDeadline
import io.livekit.android.webrtc.DataChannelManager
import io.livekit.android.webrtc.DataPacketBuffer
import io.livekit.android.webrtc.DataPacketItem
import io.livekit.android.webrtc.RTCStatsGetter
import io.livekit.android.webrtc.copy
import io.livekit.android.webrtc.isConnected
import io.livekit.android.webrtc.isDisconnected
import io.livekit.android.webrtc.peerconnection.RTCThreadToken
import io.livekit.android.webrtc.peerconnection.executeBlockingOnRTCThread
import io.livekit.android.webrtc.peerconnection.launchBlockingOnRTCThread
import io.livekit.android.webrtc.toProtoSessionDescription
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.job
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.coroutines.yield
import livekit.LivekitModels
import livekit.LivekitModels.AudioTrackFeature
import livekit.LivekitRtc
import livekit.LivekitRtc.JoinResponse
import livekit.LivekitRtc.LeaveRequest
import livekit.LivekitRtc.ReconnectResponse
import livekit.org.webrtc.DataChannel
import livekit.org.webrtc.IceCandidate
import livekit.org.webrtc.MediaConstraints
import livekit.org.webrtc.MediaStream
import livekit.org.webrtc.MediaStreamTrack
import livekit.org.webrtc.PeerConnection
import livekit.org.webrtc.PeerConnection.PeerConnectionState
import livekit.org.webrtc.PeerConnection.RTCConfiguration
import livekit.org.webrtc.RTCStatsCollectorCallback
import livekit.org.webrtc.RTCStatsReport
import livekit.org.webrtc.RtpReceiver
import livekit.org.webrtc.RtpSender
import livekit.org.webrtc.RtpTransceiver
import livekit.org.webrtc.RtpTransceiver.RtpTransceiverInit
import livekit.org.webrtc.SessionDescription
import java.nio.ByteBuffer
import java.util.Collections
import java.util.WeakHashMap
import java.util.concurrent.TimeUnit
import java.util.concurrent.locks.LockSupport
import java.util.concurrent.locks.ReentrantLock
import javax.inject.Inject
import javax.inject.Named
import javax.inject.Singleton
import kotlin.coroutines.Continuation
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

/**
 * @suppress
 */
@Singleton
class RTCEngine
@Inject
internal constructor(
    val client: SignalClient,
    private val pctFactory: PeerConnectionTransport.Factory,
    @Named(InjectionNames.DISPATCHER_IO)
    private val ioDispatcher: CoroutineDispatcher,
    private val rtcThreadToken: RTCThreadToken,
    private val dataPacketCryptorFactory: DataPacketCryptorManager.Factory,
    private val recorderGate: AudioRecorderGate,
) : SignalClient.Listener {
    internal var listener: Listener? = null

    /**
     * When the current connection attempt began, taken at the top of [joinImpl]. Cleared once the
     * primary transport connects, so the attempt is timed exactly once.
     */
    @Volatile
    private var connectStartedAtMs: Long? = null

    /**
     * Reflects the combined connection state of SignalClient and primary PeerConnection.
     */
    @FlowObservable
    @get:FlowObservable
    var connectionState: ConnectionState by flowDelegate(ConnectionState.DISCONNECTED) { newVal, oldVal ->
        if (newVal == oldVal) {
            return@flowDelegate
        }
        when (newVal) {
            ConnectionState.CONNECTED -> {
                signalSessionState = SignalSessionState(ended = false)
                if (oldVal != ConnectionState.RESUMING) {
                    recordConnectionSetupTime()
                }
                if (oldVal == ConnectionState.DISCONNECTED || oldVal == ConnectionState.CONNECTING) {
                    LKLog.d { "primary ICE connected" }
                    listener?.onEngineConnected()
                } else if (oldVal == ConnectionState.RECONNECTING) {
                    LKLog.d { "primary ICE reconnected" }
                    listener?.onEngineReconnected()
                } else if (oldVal == ConnectionState.RESUMING) {
                    listener?.onEngineResumed()
                }
            }

            ConnectionState.DISCONNECTED -> {
                LKLog.d { "primary ICE disconnected" }
                if (oldVal == ConnectionState.CONNECTED) {
                    reconnect()
                }
            }

            else -> {
            }
        }
    }

    @Volatile
    internal var reconnectType: ReconnectType = ReconnectType.DEFAULT

    @Volatile
    private var reconnectingJob: Job? = null

    /**
     * Replaced at each signal session boundary. Sender handles retain the state that owned their
     * transceiver, so cleanup cannot mutate a publisher after that session ends.
     */
    @Volatile
    private var signalSessionState = SignalSessionState(ended = true)

    @Volatile
    private var fullReconnectOnNext = false

    internal var reconnectPolicy: ReconnectPolicy = DefaultReconnectPolicy()

    private val pendingTrackResolvers: MutableMap<String, Continuation<LivekitModels.TrackInfo>> =
        mutableMapOf()

    internal var regionUrlProvider: RegionUrlProvider? = null
    private var sessionUrl: String? = null
    private var sessionToken: String? = null
    private var connectOptions: ConnectOptions? = null
    private var lastRoomOptions: RoomOptions? = null
    private var participantSid: String? = null

    internal val serverVersion: Semver?
        get() = client.serverVersion

    internal val serverInfo: ServerInfo?
        get() = client.serverInfo

    private val publisherObserver = PublisherTransportObserver(this, client, rtcThreadToken)
    private val subscriberObserver = SubscriberTransportObserver(this, client, rtcThreadToken)

    @Volatile
    internal var publisher: PeerConnectionTransport? = null

    @Volatile
    private var subscriber: PeerConnectionTransport? = null

    private var reliableDataChannel: DataChannel? = null
    private var reliableDataChannelSub: DataChannel? = null
    private var lossyDataChannel: DataChannel? = null
    private var lossyDataChannelSub: DataChannel? = null
    private var reliableDataChannelManager: DataChannelManager? = null
    private var reliableBufferedAmountJob: Job? = null
    private var reliableDataChannelSubManager: DataChannelManager? = null
    private var lossyDataChannelManager: DataChannelManager? = null
    private var lossyDataChannelSubManager: DataChannelManager? = null

    private val reliableStateLock = Object()
    private var reliableDataSequence: Int = 1
    private val reliableMessageBuffer = DataPacketBuffer(RELIABLE_RETRY_AMOUNT)
    private val reliableReceivedState = TTLMap<String, Int>(RELIABLE_RECEIVE_STATE_TTL_MS)

    private var isSubscriberPrimary = false

    /**
     * True while no session is open: before the first join, and from the start of [close] or
     * [switchSession] until a join receives its JoinResponse, or until a failed switch hands what
     * it left open back to [close]. A full reconnect neither sets nor clears it. Safe to read from
     * any thread.
     */
    @Volatile
    internal var isClosed = true
        private set

    /**
     * Whether a publish may start: the engine is open and its session has a publisher. False as
     * soon as [close] or [switchSession] begins, and during a full reconnect from its teardown
     * until the rejoin has built the new publisher.
     *
     * Neither [connectionState], which close() sets last, after the publisher is gone, nor whether
     * the signal session ended: that stays so through every connect, resume and switch until the
     * transport connects, and the publishes made meanwhile are legitimate.
     */
    internal val isPublishable: Boolean
        get() = !isClosed && publisher != null

    /**
     * Whether peer connections are still up. After a close, true means it could not release them:
     * they may still use the peer connection factory and record audio, so neither may be released.
     */
    internal val hasLiveTransport: Boolean
        get() = publisher != null || subscriber != null

    /**
     * The Room session the open engine session belongs to, reported with
     * [Listener.onEngineDisconnected]. Written under [sessionLifecycleLock].
     */
    @Volatile
    private var ownerSessionId: Long? = null

    @Volatile
    private var hasPublished = false

    /**
     * Ends a session after an unhandled failure in one of its coroutines, see
     * [onSessionCoroutineFailed]. Outlives sessions: no close cancels it.
     */
    private val failureScope = sdkCoroutineScope(FAILURE_SCOPE_NAME, ioDispatcher)

    /**
     * The coroutines that full reconnects cancelled to tear their old transport down. One that fails
     * while it unwinds was working for that transport, and must not end the session the reconnect
     * recovers. Held weakly: an entry goes away with its job.
     */
    private val cancelledByFullReconnect: MutableSet<Job> =
        Collections.synchronizedSet(Collections.newSetFromMap(WeakHashMap<Job, Boolean>()))

    /**
     * The scope of the open session's coroutines, the reconnect job among them. Replaced under
     * [sessionLifecycleLock] when a session starts; read from any thread.
     */
    @Volatile
    private var coroutineScope: CloseableCoroutineScope = newSessionScope()

    internal var e2EEManager: E2EEManager? = null
    private val dataPacketCryptorManager: DataPacketCryptorManager?
        get() = e2EEManager?.dataPacketCryptorManager

    /**
     * Note: If this lock is ever used in conjunction with the RTC thread,
     * this must be grabbed on the RTC thread to prevent deadlocks.
     */
    private var configurationLock = Mutex()

    /**
     * Prevents concurrent publisher negotiations which can cause ICE gathering
     * race conditions and connection failures.
     */
    private val negotiatePublisherMutex = Mutex()

    /**
     * Serializes [close] against itself, against the start of a session in [join] and
     * [switchSession], and against the last steps of a full reconnect's teardown. A lock rather than
     * a monitor, so that the reconnect job, closing its own session or ending its teardown, can back
     * off from a close() that is waiting for it. Never `synchronized` on it.
     */
    private val sessionLifecycleLock = ReentrantLock()

    /**
     * The reconnect job while it gives up and closes its own session on this thread, see
     * [giveUpReconnecting]. Set only around that synchronous region, never across a suspension.
     * Other coroutines can still run on this thread inside the region, from the runBlocking event
     * loops of the teardown; that is safe because every close() they reach finds [isClosed] set.
     */
    private val selfClosingJob = ThreadLocal<Job?>()

    /**
     * Whether this thread is inside a [close] or another step that holds the session lock. Code the
     * engine runs inline from there (an app's publish it aborts, resumed on this thread) must not
     * wait for a teardown: that teardown may need the lock.
     */
    internal val holdsSessionLifecycleLock: Boolean
        get() = sessionLifecycleLock.isHeldByCurrentThread

    init {
        client.listener = this
    }

    /**
     * Joins a new session.
     *
     * @param ownerSessionId the Room session this engine session belongs to; reported back with
     * [Listener.onEngineDisconnected] when the engine ends the session by itself.
     */
    suspend fun join(
        url: String,
        token: String,
        options: ConnectOptions,
        roomOptions: RoomOptions,
        ownerSessionId: Long? = null,
    ): JoinResponse {
        if (publisher != null || subscriber != null) {
            // A previous attempt was abandoned after it had built its peer connections. They
            // belong to another session and must not be picked up by this one.
            LKLog.w { "Found a transport left over from an abandoned connection attempt, closing it." }
            closeResources("Stale transport")
        }
        val joinScope = withSessionLifecycle {
            coroutineScope.close()
            coroutineScope = newSessionScope()
            this.ownerSessionId = ownerSessionId
            sessionUrl = url
            sessionToken = token
            connectOptions = options
            lastRoomOptions = roomOptions
            coroutineScope
        }
        var joined = false
        try {
            return joinImpl(url, token, options, roomOptions).also { joined = true }
        } finally {
            if (!joined) {
                abortUnopenedSession(joinScope)
            }
        }
    }

    /**
     * Releases what a [join] that failed or was cancelled before it opened the session left behind.
     * The signal client counts itself connected, and starts its request queue and its pings, as soon
     * as the join response arrives, before the join resumes, while [close] does nothing until the
     * session is open.
     *
     * @param joinScope the scope [join] began the session with. A session begun since, by another
     * join or a switch, is left alone.
     */
    private fun abortUnopenedSession(joinScope: CloseableCoroutineScope) {
        withSessionLifecycle {
            if (!isClosed || coroutineScope !== joinScope) {
                // The session opened, and whoever cancelled or failed the join closes it; or the
                // engine belongs to a newer session.
                return
            }
            try {
                // Goes out only when the server has admitted this participant.
                client.sendLeave()
                // Keeps the queued requests: the connection may be retried in another region.
                client.close(reason = "Join aborted", shouldClearQueuedRequests = false)
            } catch (e: Exception) {
                LKLog.w(e) { "Failed to release the signal connection of an aborted join." }
            }
            abortPendingPublishTracks()
            connectStartedAtMs = null
            sessionUrl = null
            sessionToken = null
            connectOptions = null
            lastRoomOptions = null
            // CONNECTING -> DISCONNECTED has no side effects: only a CONNECTED session reconnects.
            connectionState = ConnectionState.DISCONNECTED
        }
    }

    /**
     * Hands the time from the start of [joinImpl] to the primary transport connecting to the
     * publisher, which lowers the start bitrate hint for a slow connection. Runs for the initial
     * join and for a full reconnect, which both go through [joinImpl] and build a new publisher;
     * a resume keeps its peer connections and their estimator, so it never records one. The
     * publisher also knows when the attempt began, so a video offer created before this fires
     * (an app publishing as soon as the join completes) uses the time elapsed so far.
     */
    private fun recordConnectionSetupTime() {
        val startedAtMs = connectStartedAtMs ?: return
        connectStartedAtMs = null
        val setupTime = (SystemClock.elapsedRealtime() - startedAtMs).milliseconds
        LKLog.i { "connection setup took ${setupTime.inWholeMilliseconds} ms" }
        publisher?.setConnectionSetupTime(setupTime)
    }

    /**
     * Joins the session over a new signal connection and builds its peer connections.
     *
     * @param reopenSession whether the JoinResponse opens the session ([isClosed] false). A full
     * reconnect rejoins a session that is already open and passes false, so that it cannot reopen
     * a session that a [close] or [switchSession] begun meanwhile is taking down.
     */
    suspend fun joinImpl(
        url: String,
        token: String,
        options: ConnectOptions,
        roomOptions: RoomOptions,
        reopenSession: Boolean = true,
    ): JoinResponse = coroutineScope {
        // A cancelled caller must not touch the connection: whatever session is current by now
        // belongs to someone else.
        ensureActive()
        val startedAtMs = SystemClock.elapsedRealtime()
        connectStartedAtMs = startedAtMs
        if (connectionState == ConnectionState.DISCONNECTED) {
            connectionState = ConnectionState.CONNECTING
        }
        val joinResponse = client.join(url, token, options, roomOptions)
        ensureActive()

        listener?.onJoinResponse(joinResponse)
        if (reopenSession) {
            isClosed = false
        }
        listener?.onSignalConnected(false)

        isSubscriberPrimary = joinResponse.subscriberPrimary

        configure(joinResponse, options)
        // The publisher created above needs the attempt's start time before its first offer, in
        // case video is published before the primary transport connects.
        publisher?.setConnectStartedAt(startedAtMs)

        // After a full reconnect `hasPublished` is still set and the reconnect loop waits on
        // publisher ICE, so negotiate here or that wait stalls when fastPublish is unset.
        if (!isSubscriberPrimary || joinResponse.fastPublish || hasPublished) {
            negotiatePublisher()
        }
        client.onReadyForResponses()

        return@coroutineScope joinResponse
    }

    /**
     * Tears down the current session's transport (peer connections, data channels,
     * signal socket) and joins a new session with the given credentials, without
     * passing through the DISCONNECTED state. Local track objects are untouched;
     * the caller is responsible for republishing them.
     *
     * @param ownerSessionId the Room session the new engine session belongs to, as for [join].
     */
    internal suspend fun switchSession(
        url: String,
        token: String,
        options: ConnectOptions,
        roomOptions: RoomOptions,
        ownerSessionId: Long? = null,
    ): JoinResponse {
        LKLog.v { "Switching session to new room" }
        // Suppress reconnect attempts while the old transport is torn down, and wait
        // for any in-flight reconnect to fully unwind before touching the transport.
        //
        // The reconnect job is cancelled before the engine is marked closed: seeing the
        // closed flag it would give up and fall through to its failure tail.
        val reconnectJob = reconnectingJob
        reconnectJob?.cancel()
        // Under the lock: a close() in progress finishes first, and one arriving later finds the
        // session closed. From here on the engine belongs to the new session: a close that wins
        // the lock first reports the old one.
        withSessionLifecycle {
            isClosed = true
            this.ownerSessionId = ownerSessionId
        }
        try {
            // Before anything unwinds, the reconnect job's republish included: publish cleanup
            // from here on must leave the old publisher alone, and a publish waiting for the old
            // server fails now.
            endSignalSession()
            abortPendingPublishTracks()
            reconnectJob?.join()
            reconnectingJob = null
            fullReconnectOnNext = false
            // Tell the old room right away: closing the socket alone leaves the old peer
            // looking at a participant the server still waits for.
            client.sendLeave()
            val oldScope = withSessionLifecycle {
                coroutineScope.also {
                    it.close()
                    coroutineScope = newSessionScope()
                }
            }
            drainInFlightJobs(oldScope, excluding = null)
            closeResources("Switching room")
            resetReliableState()
            hasPublished = false
            participantSid = null
            sessionUrl = url
            sessionToken = token
            connectOptions = options
            lastRoomOptions = roomOptions
            // CONNECTED -> CONNECTING has no delegate side effects; going through
            // DISCONNECTED would trigger an automatic reconnect.
            connectionState = ConnectionState.CONNECTING
            // The teardown above blocks without observing cancellation. A switch replaced
            // in the meantime must not go on to open a connection nobody owns.
            currentCoroutineContext().ensureActive()
            return joinImpl(url, token, options, roomOptions)
        } catch (e: Throwable) {
            // joinImpl resets isClosed only on success; restore closability so a
            // subsequent close() can reclaim whatever this attempt left open —
            // including old peer connections if the switch was cancelled at the
            // reconnectingJob join, before closeResources ran.
            isClosed = false
            throw e
        }
    }

    private suspend fun configure(joinResponse: JoinResponse, connectOptions: ConnectOptions) {
        launchBlockingOnRTCThread(rtcThreadToken) {
            configurationLock.withCheckLock(
                {
                    ensureActive()
                    if (publisher != null && subscriber != null) {
                        // already configured
                        return@launchBlockingOnRTCThread
                    }
                },
            ) {
                participantSid = if (joinResponse.hasParticipant()) {
                    joinResponse.participant.sid
                } else {
                    null
                }

                // Setup peer connections
                val rtcConfig = makeRTCConfig(Either.Left(joinResponse), connectOptions)

                publisher?.close()
                publisher = pctFactory.create(
                    rtcConfig,
                    publisherObserver,
                    publisherObserver,
                )
                subscriber?.close()
                subscriber = try {
                    pctFactory.create(
                        rtcConfig,
                        subscriberObserver,
                        null,
                    )
                } catch (e: Exception) {
                    // A publisher without its subscriber is never used; release its native
                    // PeerConnection now instead of leaving it for a later teardown.
                    publisher?.close()
                    publisher = null
                    throw e
                }

                val connectionStateListener = primaryConnectionStateListener()

                if (joinResponse.subscriberPrimary) {
                    // in subscriber primary mode, server side opens sub data channels.
                    subscriberObserver.dataChannelListener = onDataChannel@{ dataChannel: DataChannel ->
                        when (dataChannel.label()) {
                            RELIABLE_DATA_CHANNEL_LABEL -> reliableDataChannelSub = dataChannel
                            LOSSY_DATA_CHANNEL_LABEL -> lossyDataChannelSub = dataChannel
                            else -> return@onDataChannel
                        }
                        dataChannel.registerObserver(DataChannelObserver(dataChannel))
                    }

                    subscriberObserver.connectionChangeListener = connectionStateListener
                    // Also reconnect on publisher disconnect
                    publisherObserver.connectionChangeListener = { newState ->
                        if (newState.isDisconnected()) {
                            reconnect()
                        }
                    }
                } else {
                    publisherObserver.connectionChangeListener = connectionStateListener
                }

                ensureActive()
                // data channels
                val reliableInit = DataChannel.Init()
                reliableInit.ordered = true
                reliableDataChannel = publisher?.withPeerConnection {
                    createDataChannel(
                        RELIABLE_DATA_CHANNEL_LABEL,
                        reliableInit,
                    ).also { dataChannel ->

                        val dataChannelManager = DataChannelManager(dataChannel, DataChannelObserver(dataChannel), rtcThreadToken)
                        reliableDataChannelManager = dataChannelManager
                        dataChannel.registerObserver(dataChannelManager)
                        reliableBufferedAmountJob?.cancel()
                        reliableBufferedAmountJob = coroutineScope.launch(CoroutineName("RTCEngine.bufferedAmount")) {
                            dataChannelManager::bufferedAmount.flow.collect { bufferedAmount ->
                                synchronized(reliableStateLock) {
                                    reliableMessageBuffer.trim(bufferedAmount)
                                }
                            }
                        }
                    }
                }

                ensureActive()
                val lossyInit = DataChannel.Init()
                lossyInit.ordered = false
                lossyInit.maxRetransmits = 0
                lossyDataChannel = publisher?.withPeerConnection {
                    createDataChannel(
                        LOSSY_DATA_CHANNEL_LABEL,
                        lossyInit,
                    ).also { dataChannel ->
                        lossyDataChannelManager = DataChannelManager(dataChannel, DataChannelObserver(dataChannel), rtcThreadToken)
                        dataChannel.registerObserver(lossyDataChannelManager)
                    }
                }
            }
        }
    }

    /**
     * Follows the primary transport's connection state. A closing session's transport keeps
     * reporting until close() removes this listener; connected again, it would reopen the signal
     * session and bring the room back from DISCONNECTED, so it is ignored.
     */
    private fun primaryConnectionStateListener(): PeerConnectionStateListener = stateListener@{ newState ->
        if (isClosed) {
            return@stateListener
        }
        LKLog.v { "onIceConnection new state: $newState" }
        if (newState.isConnected()) {
            connectionState = ConnectionState.CONNECTED
        } else if (newState.isDisconnected()) {
            connectionState = ConnectionState.DISCONNECTED
        }
    }

    /**
     * @param builder an optional builder to include other parameters related to the track
     */
    suspend fun addTrack(
        cid: String,
        name: String,
        kind: LivekitModels.TrackType,
        stream: String?,
        builder: LivekitRtc.AddTrackRequest.Builder = LivekitRtc.AddTrackRequest.newBuilder(),
    ): LivekitModels.TrackInfo {
        synchronized(pendingTrackResolvers) {
            if (pendingTrackResolvers[cid] != null) {
                throw TrackException.DuplicateTrackException("Track with same ID $cid has already been published!")
            }
        }

        // Suspend until signal client receives message confirming track publication.
        return withDeadline(20.seconds) {
            suspendCancellableCoroutine { cont ->
                // This block runs even for a caller that is already cancelled. Its request must not
                // be sent: queued requests outlive a closing session, so a later one could get it.
                if (!cont.isActive) {
                    return@suspendCancellableCoroutine
                }
                synchronized(pendingTrackResolvers) {
                    pendingTrackResolvers[cid] = cont
                }
                cont.invokeOnCancellation {
                    synchronized(pendingTrackResolvers) {
                        if (pendingTrackResolvers[cid] === cont) {
                            pendingTrackResolvers.remove(cid)
                        }
                    }
                }
                client.sendAddTrack(
                    cid = cid,
                    name = name,
                    type = kind,
                    stream = stream,
                    builder = builder,
                )
            }
        }
    }

    internal suspend fun createSenderTransceiver(
        rtcTrack: MediaStreamTrack,
        transInit: RtpTransceiverInit,
    ): SenderTransceiverHandle? {
        val sessionState = signalSessionState
        val publisher = publisher ?: return null
        val transceiver = publisher.withPeerConnection {
            addTransceiver(rtcTrack, transInit)
        } ?: return null
        return SenderTransceiverHandle(publisher, transceiver, sessionState)
    }

    fun updateSubscriptionPermissions(
        allParticipants: Boolean,
        participantTrackPermissions: List<ParticipantTrackPermission>,
    ) {
        client.sendUpdateSubscriptionPermissions(allParticipants, participantTrackPermissions)
    }

    fun updateMuteStatus(sid: String, muted: Boolean) {
        client.sendMuteTrack(sid, muted)
    }

    fun updateLocalAudioTrack(sid: String, features: Collection<AudioTrackFeature>) {
        client.sendUpdateLocalAudioTrack(sid, features)
    }

    /**
     * Closes the current session.
     *
     * Exclusive: a caller arriving while another close is tearing the session down waits for
     * it to finish, so that by the time any close() returns the old session is fully gone and
     * a following [join] cannot be torn down by a teardown still in flight.
     *
     * Before the transport goes down, it waits (bounded) for the session's coroutines, the
     * reconnect job included: a republish still running would otherwise carry on into the
     * teardown. The one exception is the reconnect job closing its own session when it gives up.
     * Then the listener stops its own users of the transport, see [Listener.onTransportClosing].
     * A teardown step that fails is logged and the teardown goes on; an interrupt pending on the
     * calling thread is held back until the teardown is done.
     *
     * @param sendLeave tells the server that this participant leaves, before the connection closes:
     * for a session the server may have admitted that nobody has told yet.
     * @return whether this call closed the session. False when it was already closed, in which
     * case whoever closed it is the one to report the disconnect.
     */
    fun close(reason: String = "Normal Closure", sendLeave: Boolean = false): Boolean =
        closeSession(reason, sendLeave) != null

    /**
     * A session that [closeSession] closed.
     *
     * @property ownerSessionId the Room session it belonged to, see [join].
     */
    internal class ClosedSession(val ownerSessionId: Long?)

    /**
     * The body of [close]. When called by the reconnect job giving up ([selfClosingJob] set), it
     * closes only the session the job belongs to, and backs off from a close() already under way.
     *
     * @param sendLeave see [close].
     * @param expectedSessionJob when set, closes the session only while this is still the open
     * session's job: a failure of an ended session's coroutine must not close the next session.
     * @return the session this call closed, even when a later step of its teardown failed; null
     * when it closed nothing.
     */
    internal fun closeSession(reason: String, sendLeave: Boolean = false, expectedSessionJob: Job? = null): ClosedSession? {
        // Held back until the teardown is done: with the flag set, every blocking step below would
        // throw at once and leave the session half closed.
        val wasInterrupted = Thread.interrupted()
        try {
            val self = selfClosingJob.get()
            if (!lockSessionLifecycle(self)) {
                return null
            }
            try {
                if (isClosed) {
                    return null
                }
                if (self != null && !isSessionCoroutine(self)) {
                    // A reconnect job of an earlier session never closes a newer one.
                    return null
                }
                if (expectedSessionJob != null && coroutineScope.coroutineContext.job !== expectedSessionJob) {
                    // The expected session has ended already, and whoever ended it reports it.
                    return null
                }
                LKLog.v { "Close - $reason" }
                isClosed = true
                val closed = ClosedSession(ownerSessionId)
                if (sendLeave) {
                    // Once the session counts as closed: a server Leave answering it closes nothing more.
                    teardownStep("send leave") { client.sendLeave() }
                }
                val reconnectJob = reconnectingJob
                reconnectingJob = null
                // Before anything unwinds: publish cleanup from here on must leave the publisher
                // alone, and a publish waiting for the server fails now.
                endSignalSession()
                teardownStep("abort pending publishes") { abortPendingPublishTracks() }
                reconnectJob?.cancel()
                val oldScope = coroutineScope
                oldScope.close()
                // The reconnect job too, unless it is the caller: a republish still running would
                // otherwise carry on into the teardown below.
                teardownStep("wait for the session's coroutines") {
                    runBlocking { drainInFlightJobs(oldScope, excluding = self, alsoWaitFor = reconnectJob) }
                }
                // After the drain, so that what the session's coroutines started on their way out
                // is stopped too.
                teardownStep("stop the transport's users") { listener?.onTransportClosing() }
                clearSessionFields()
                teardownStep("release the transport") { closeResources(reason) }
                teardownStep("publish DISCONNECTED") { connectionState = ConnectionState.DISCONNECTED }
                resetReliableState()
                return closed
            } finally {
                sessionLifecycleLock.unlock()
            }
        } finally {
            if (wasInterrupted) {
                Thread.currentThread().interrupt()
            }
        }
    }

    /**
     * Takes [sessionLifecycleLock]. [self], the reconnect job closing its own session or ending its
     * teardown, does not wait for a close() that holds it: that close may be waiting for [self], and
     * owns the outcome.
     *
     * @return false when [self] backed off.
     */
    private fun lockSessionLifecycle(self: Job?): Boolean {
        if (self == null) {
            sessionLifecycleLock.lock()
            return true
        }
        while (!sessionLifecycleLock.tryLock()) {
            if (isClosed) {
                return false
            }
            LockSupport.parkNanos(SELF_CLOSE_POLL_NANOS)
        }
        return true
    }

    private inline fun <T> withSessionLifecycle(block: () -> T): T {
        sessionLifecycleLock.lock()
        try {
            return block()
        } finally {
            sessionLifecycleLock.unlock()
        }
    }

    private fun isSessionCoroutine(job: Job): Boolean =
        coroutineScope.coroutineContext.job.children.any { it === job }

    /**
     * A scope for a new session's coroutines. One of them that fails ends that session, see
     * [onSessionCoroutineFailed].
     */
    private fun newSessionScope(): CloseableCoroutineScope {
        val sessionJob = SupervisorJob()
        return closeableSdkCoroutineScope(SESSION_SCOPE_NAME, ioDispatcher, sessionJob) { context, _ ->
            onSessionCoroutineFailed(sessionJob, context[Job])
        }
    }

    /**
     * Ends the session of [sessionJob] after its coroutine [failedJob] failed, unless that session
     * has ended already. The engine's coroutines are the session (reconnect, offers and answers,
     * negotiation): after one of them failed the transport is in an unknown state, and a disconnect
     * the app handles beats a session that silently stalls.
     *
     * Called by the session scope's exception handler, on the failed coroutine's thread and before
     * that coroutine has completed. A close waits for the session's coroutines, so the work goes to
     * [failureScope], which first waits for the failed coroutine to complete.
     */
    private fun onSessionCoroutineFailed(sessionJob: Job, failedJob: Job?) {
        failureScope.launch(CoroutineName("RTCEngine.failSession")) {
            failedJob?.join()
            if (failedJob != null && failedJob in cancelledByFullReconnect) {
                LKLog.w { "Work for a transport that a full reconnect replaced failed; the session goes on." }
                return@launch
            }
            endFailedSession(sessionJob)
        }
    }

    /**
     * Closes the session of [sessionJob] if it is still open, then reports it outside the session
     * lock: the report takes the room's state lock.
     *
     * The session is marked closed before its teardown begins, so a teardown that an [Error] stops
     * partway has still closed it, and no one else would report it. It is reported all the same, and
     * the Error is rethrown after the report.
     */
    private fun endFailedSession(sessionJob: Job) {
        if (!lockSessionLifecycle(selfClosingJob.get())) {
            return
        }
        var teardownError: Throwable? = null
        val closed = try {
            val wasOpen = !isClosed
            val owner = ownerSessionId
            try {
                // The server has not ended the session: tell it, so the participant leaves at once.
                closeSession("Internal error", sendLeave = true, expectedSessionJob = sessionJob)
            } catch (t: Throwable) {
                teardownError = t
                // The lock is held throughout: only this call can have marked the session closed.
                ClosedSession(owner).takeIf { wasOpen && isClosed }
            }
        } finally {
            sessionLifecycleLock.unlock()
        }
        if (closed != null) {
            try {
                listener?.onEngineDisconnected(DisconnectReason.UNKNOWN_REASON, closed.ownerSessionId)
            } catch (e: Exception) {
                reportContainedFailure(FAILURE_SCOPE_NAME, e) { "Failed to report a session that ended after an internal error." }
            }
        }
        teardownError?.let { throw it }
    }

    /**
     * Runs one step of a session teardown, so that a step that fails cannot skip the ones after
     * it. A failure is reported, and logged without letting the app's logger fail the teardown. Not
     * for suspending code: a CancellationException here can only come out of an inner runBlocking.
     */
    private inline fun teardownStep(what: String, block: () -> Unit) {
        try {
            block()
        } catch (e: Exception) {
            reportContainedFailure(TEARDOWN_FAILURE_SITE, e) { "Failed to $what during a session teardown." }
        }
    }

    private fun clearSessionFields() {
        hasPublished = false
        connectStartedAtMs = null
        sessionUrl = null
        sessionToken = null
        connectOptions = null
        lastRoomOptions = null
        participantSid = null
        regionUrlProvider = null
    }

    private fun resetReliableState() {
        synchronized(reliableStateLock) {
            reliableDataSequence = 1
            reliableMessageBuffer.clear()
            reliableReceivedState.clear()
        }
    }

    /**
     * Releases the session's transport: the data channels and peer connections, then the recorder,
     * then the signal connection. The last two run even when the first part fails.
     *
     * @param owner set by a full reconnect, which tears down the transport of a session that goes on.
     * Its job may get here after a close() stopped waiting for it, and after the next session began:
     * the recorder and the signal connection are then released only while [owner]'s session is still
     * the open one. Otherwise whoever ended that session released them, and the ones there now belong
     * to another session.
     * @throws Exception when the peer connections could not be released, after the last two steps.
     * The recorder is then kept running, since native code may still record for one of the
     * publisher's senders; the next teardown, at the latest the next join's, tries again.
     */
    private fun closeResources(reason: String, owner: ReconnectOwner? = null) {
        val failure = try {
            // Publisher offers run in the transport's own scope, outside drainInFlightJobs.
            // Must happen off the RTC thread, before the dispose below claims it.
            runBlocking {
                publisher?.drainPendingOffer(TEARDOWN_DRAIN_TIMEOUT)
                publisher?.drainStats(TEARDOWN_DRAIN_TIMEOUT)
                subscriber?.drainStats(TEARDOWN_DRAIN_TIMEOUT)
            }
            executeBlockingOnRTCThread(rtcThreadToken) {
                runBlocking {
                    configurationLock.withLock {
                        publisherObserver.connectionChangeListener = null
                        subscriberObserver.connectionChangeListener = null

                        // Data channels must go down before the peer connections:
                        // disposing a PeerConnection tears down its SCTP transport on
                        // the network thread, firing state/buffered-amount callbacks
                        // into any still-registered observers whose calls back into the
                        // mid-teardown native channel crash (disengaged-optional abort
                        // on network_thread).
                        reliableBufferedAmountJob?.cancel()
                        reliableBufferedAmountJob = null
                        reliableDataChannelManager?.dispose()
                        reliableDataChannelManager = null
                        reliableDataChannel = null
                        reliableDataChannelSubManager?.dispose()
                        reliableDataChannelSubManager = null
                        releaseSubscriberDataChannel(reliableDataChannelSub)
                        reliableDataChannelSub = null
                        lossyDataChannelManager?.dispose()
                        lossyDataChannelManager = null
                        lossyDataChannel = null
                        lossyDataChannelSubManager?.dispose()
                        lossyDataChannelSubManager = null
                        releaseSubscriberDataChannel(lossyDataChannelSub)
                        lossyDataChannelSub = null

                        publisher?.closeBlocking()
                        publisher = null
                        subscriber?.closeBlocking()
                        subscriber = null
                        isSubscriberPrimary = false
                    }
                }
            }
            null
        } catch (e: Exception) {
            e
        }
        if (owner == null) {
            releaseRecorderAndSignalClient(reason)
        } else if (lockSessionLifecycle(owner.job)) {
            // Under the lock, no close() or join can end or replace the session meanwhile. The job
            // backs off from a close() that holds it: that close releases them itself.
            try {
                if (isOpenSession(owner.scope)) {
                    releaseRecorderAndSignalClient(reason)
                } else {
                    LKLog.d { "The session ended during its full reconnect; leaving the recorder and signal client alone." }
                }
            } finally {
                sessionLifecycleLock.unlock()
            }
        }
        // A join, switch or full reconnect must not go on to build its session next to the
        // transport that is still there.
        failure?.let { throw it }
    }

    /**
     * The last two steps of [closeResources]. Each one runs even when the other fails, also when the
     * app's logger does.
     */
    private fun releaseRecorderAndSignalClient(reason: String) {
        teardownStep("release the recorder") {
            if (publisher == null) {
                recorderGate.onTransportClosed()
            } else {
                LKLog.e { "Peer connections were not released; keeping the recorder running." }
            }
        }
        teardownStep("close the signal client") { client.close(reason = reason) }
    }

    /**
     * A full reconnect, as the owner of the session whose transport it tears down: the session's
     * scope, taken when the reconnect job was launched, and the job.
     */
    private class ReconnectOwner(val scope: CloseableCoroutineScope, val job: Job)

    /**
     * Whether [scope] belongs to the open session: none was closed or begun since it was taken.
     */
    private fun isOpenSession(scope: CloseableCoroutineScope): Boolean = !isClosed && coroutineScope === scope

    /**
     * The channels the server opens on the subscriber have no manager to dispose them. Left
     * alone, each session's native channels and observers stay referenced from Java for good,
     * which adds up when one room serves hundreds of sessions.
     */
    private fun releaseSubscriberDataChannel(dataChannel: DataChannel?) {
        dataChannel ?: return
        try {
            dataChannel.unregisterObserver()
            dataChannel.dispose()
        } catch (e: IllegalStateException) {
            LKLog.d(e) { "Subscriber data channel was already released." }
        }
    }

    /**
     * Marks the current signal session as finished, so publish cleanup that resumes afterwards
     * leaves the publisher alone.
     *
     * Precedes [abortPendingPublishTracks]: each abort unwinds a publish into that cleanup, and
     * on some paths the reconnect which would otherwise end the session only runs later, when
     * the socket closes.
     */
    private fun endSignalSession() {
        signalSessionState = SignalSessionState(ended = true)
    }

    private fun abortPendingPublishTracks() {
        synchronized(pendingTrackResolvers) {
            pendingTrackResolvers.values.forEach {
                it.resumeWithException(TrackException.PublishException("pending track aborted"))
            }
            pendingTrackResolvers.clear()
        }
    }

    /**
     * Waits for the in-flight coroutines of a just-closed scope (e.g. a server
     * offer mid setRemoteDescription/createAnswer) to unwind before the peer
     * connections are disposed — disposing while a native SDP operation is still
     * executing crashes on the webrtc network thread. Bounded so teardown can
     * never hang on a native operation that fails to complete.
     *
     * @param excluding a coroutine not to wait for: the caller, when it runs in [scope].
     * @param alsoWaitFor a coroutine to wait for as well, a child of [scope] or not: the reconnect
     * job is registered only after it has started.
     * @param cancelFirst cancels them first, for a full reconnect, which tears the transport down
     * while the session goes on. They are remembered in [cancelledByFullReconnect].
     */
    private suspend fun drainInFlightJobs(
        scope: CloseableCoroutineScope,
        excluding: Job?,
        alsoWaitFor: Job? = null,
        cancelFirst: Boolean = false,
    ) {
        val inFlight = (scope.coroutineContext.job.children + listOfNotNull(alsoWaitFor))
            .filter { it !== excluding && !it.isCompleted }
            .distinct()
            .toList()
        if (inFlight.isEmpty()) {
            return
        }
        if (cancelFirst) {
            // Before the cancel: a coroutine can fail as it unwinds, and its failure is checked here.
            cancelledByFullReconnect.addAll(inFlight)
            inFlight.forEach { it.cancel() }
        }
        try {
            withDeadline(TEARDOWN_DRAIN_TIMEOUT) {
                inFlight.forEach { it.join() }
            }
        } catch (e: TimeoutException) {
            LKLog.w(e) { "Timed out waiting for in-flight engine work to finish before teardown." }
        }
    }

    /**
     * reconnect Signal and PeerConnections
     */
    @Synchronized
    @VisibleForTesting(otherwise = VisibleForTesting.PACKAGE_PRIVATE)
    fun reconnect() {
        if (reconnectingJob?.isActive == true) {
            LKLog.d { "Reconnection is already in progress" }
            return
        }
        if (this.isClosed) {
            LKLog.d { "Skip reconnection - engine is closed" }
            return
        }
        var url = sessionUrl
        val token = sessionToken
        if (url == null || token == null) {
            LKLog.w { "couldn't reconnect, no url or no token" }
            return
        }
        val forceFullReconnect = fullReconnectOnNext
        fullReconnectOnNext = false
        endSignalSession()
        // The job's own session. A close or a switch replaces the field, and the job, cancelled by
        // then, must not reach into the next session.
        val sessionScope = coroutineScope
        val job = sessionScope.launch(CoroutineName("RTCEngine.reconnect")) {
            var hasResumedOnce = false
            var hasReconnectedOnce = false

            val reconnectStartTime = SystemClock.elapsedRealtime()
            val reconnectPolicy = this@RTCEngine.reconnectPolicy

            for (retries in 0 until MAX_RECONNECT_RETRIES) {
                // First try use previously valid url.
                if (retries != 0) {
                    try {
                        url = regionUrlProvider?.getNextBestRegionUrl() ?: url
                    } catch (e: Exception) {
                        e.rethrowIfCancellationSignal()
                        LKLog.d(e) { "Exception while getting next best region url while reconnecting." }
                    }
                }

                ensureActive()
                if (retries != 0) {
                    yield()
                }

                if (isClosed) {
                    LKLog.v { "RTCEngine closed, aborting reconnection" }
                    break
                }

                val reconnectContext = ReconnectContext(
                    retryCount = retries,
                    elapsedTime = (SystemClock.elapsedRealtime() - reconnectStartTime).milliseconds,
                )
                val startDelay = nextRetryDelay(reconnectPolicy, reconnectContext)
                if (startDelay == null) {
                    LKLog.i { "cancelling reconnection due to policy." }
                    break
                }

                LKLog.i { "Reconnecting to signal, attempt ${retries + 1}" }
                delay(startDelay)

                val isFullReconnect = when (reconnectType) {
                    // full reconnect after first try.
                    ReconnectType.DEFAULT -> retries != 0 || forceFullReconnect
                    ReconnectType.FORCE_SOFT_RECONNECT -> false
                    ReconnectType.FORCE_FULL_RECONNECT -> true
                }

                var lastMessageSeq: Int? = null
                val connectOptions = connectOptions ?: ConnectOptions()
                if (isFullReconnect) {
                    LKLog.v { "Attempting full reconnect." }

                    if (!hasReconnectedOnce) {
                        hasReconnectedOnce = true
                        listener?.onEngineReconnecting()
                    }
                    connectionState = ConnectionState.RECONNECTING
                    try {
                        // A close() that ended the session meanwhile stopped the transport's users,
                        // and the ones running now may be the next session's.
                        if (isOpenSession(sessionScope)) {
                            listener?.onTransportClosing()
                        }
                        ensureSessionOpen()
                        // Same reason as in close(): a server offer still applying its SDP
                        // must not have its peer connection disposed underneath it. The scope
                        // stays open here because this job lives in it, so the old session's
                        // other work is cancelled job by job instead.
                        drainInFlightJobs(sessionScope, excluding = coroutineContext.job, cancelFirst = true)
                        ensureSessionOpen()
                        closeResources("Full Reconnecting", ReconnectOwner(sessionScope, coroutineContext.job))
                        // The teardown blocks without observing cancellation. A close() or switch
                        // that began meanwhile owns the session: a rejoin would act on whatever
                        // session is current by then.
                        ensureSessionOpen()
                        listener?.onFullReconnecting()
                        joinImpl(url!!, token, connectOptions, lastRoomOptions ?: RoomOptions(), reopenSession = false)
                    } catch (e: Exception) {
                        e.rethrowIfCancellationSignal()
                        LKLog.w(e) { "Error during reconnection." }
                        // reconnect failed, retry.
                        continue
                    }
                } else {
                    if (!hasResumedOnce) {
                        hasResumedOnce = true
                        listener?.onEngineResuming()
                    }
                    connectionState = ConnectionState.RESUMING
                    LKLog.v { "Attempting soft reconnect." }
                    subscriber?.prepareForIceRestart()
                    try {
                        val response = client.reconnect(url!!, token, participantSid)
                        if (response is Either.Left) {
                            val reconnectResponse = response.value
                            val rtcConfig = makeRTCConfig(Either.Right(reconnectResponse), connectOptions)
                            subscriber?.updateRTCConfig(rtcConfig)
                            publisher?.updateRTCConfig(rtcConfig)
                            lastMessageSeq = reconnectResponse.lastMessageSeq
                        } else {
                            LKLog.w { "Did not receive reconnect response" }
                        }
                        client.onReadyForResponses()
                    } catch (e: Exception) {
                        e.rethrowIfCancellationSignal()
                        LKLog.w(e) { "Error during reconnection." }
                        // ws reconnect failed, retry.
                        continue
                    }

                    LKLog.v { "ws reconnected, restarting ICE" }
                    if (!resyncResumedSession()) {
                        continue
                    }

                    // trigger publisher reconnect
                    // only restart publisher if it's needed
                    if (hasPublished) {
                        negotiatePublisher()
                    }
                }

                ensureActive()
                if (isClosed) {
                    LKLog.v { "RTCEngine closed, aborting reconnection" }
                    break
                }

                withTimeoutOrNull(MAX_ICE_CONNECT_TIMEOUT_MS.toLong()) {
                    // wait until publisher ICE connected
                    var publisherWaitJob: Job? = null
                    if (hasPublished) {
                        publisherWaitJob = launch {
                            publisherObserver.waitUntilConnected()
                        }
                    }

                    // wait until subscriber ICE connected
                    val subscriberWaitJob = launch {
                        subscriberObserver.waitUntilConnected()
                    }

                    listOfNotNull(publisherWaitJob, subscriberWaitJob)
                        .joinAll()
                }

                ensureActive()
                if (isClosed) {
                    LKLog.v { "RTCEngine closed, aborting reconnection" }
                    break
                }

                val subscriberConnected = subscriber?.isConnected() == true
                val publisherConnected = !hasPublished || publisher?.isConnected() == true
                if ((connectionState == ConnectionState.CONNECTED || connectionState == ConnectionState.RESUMING) &&
                    subscriberConnected &&
                    publisherConnected
                ) {
                    if (connectionState == ConnectionState.RESUMING) {
                        connectionState = ConnectionState.CONNECTED
                    }
                    if (lastMessageSeq != null) {
                        resendReliableMessagesForResume(lastMessageSeq).onFailure { e ->
                            LKLog.w(e) {
                                "Reliable data replay did not complete on resume; " +
                                    "buffered items remain queued for the next resume."
                            }
                        }
                    }
                    // A close() or switch that began while this attempt finished owns the session:
                    // neither the request queue nor the republish may start for it.
                    ensureActive()
                    if (isClosed) {
                        LKLog.v { "RTCEngine closed, aborting reconnection" }
                        break
                    }
                    // Is connected, notify and return.
                    regionUrlProvider?.clearAttemptedRegions()
                    client.onPCConnected()
                    completeReconnect(isFullReconnect)
                    return@launch
                }

                // Didn't manage to reconnect, check if should continue to next attempt.
                val curReconnectTime = SystemClock.elapsedRealtime() - reconnectStartTime
                if (curReconnectTime > MAX_RECONNECT_TIMEOUT) {
                    break
                }
            }

            // Reached with the engine already closed when the loop above gave up because of
            // it; then the closer owns the outcome.
            giveUpReconnecting(coroutineContext.job)
        }

        reconnectingJob = job
        job.invokeOnCompletion {
            if (reconnectingJob == job) {
                reconnectingJob = null
            }
        }
    }

    /**
     * The reconnect job's give-up: closes the session [self], the job, belongs to and reports the
     * disconnect. Does nothing when another close() owns the session by now, or when the session
     * the job belonged to has ended.
     */
    @VisibleForTesting
    internal fun giveUpReconnecting(self: Job) {
        // close() waits for the session's coroutines, which would include the caller.
        selfClosingJob.set(self)
        try {
            val closed = closeSession("Failed reconnecting") ?: return
            // The session is closed either way: a failed report must not fail the job.
            try {
                listener?.onEngineDisconnected(DisconnectReason.UNKNOWN_REASON, closed.ownerSessionId)
            } catch (e: Exception) {
                reportContainedFailure(GIVE_UP_FAILURE_SITE, e) { "Failed to report a reconnect that gave up." }
            }
        } finally {
            selfClosingJob.remove()
        }
    }

    /**
     * Ends the reconnect job as a cancellation once its session is closing. The teardown it may be
     * in the middle of blocks without observing cancellation, and the close() or switch that began
     * meanwhile owns the session.
     */
    private fun CoroutineScope.ensureSessionOpen() {
        ensureActive()
        if (isClosed) {
            throw CancellationException("The session is closing.")
        }
    }

    /**
     * Brings the server up to date with a resumed session (the SyncState). A resume it cannot be
     * brought up to date with leaves the server with a stale view of this client, so it counts as a
     * failed attempt; the next one rebuilds the session with a full reconnect.
     *
     * The call does not suspend, so a CancellationException out of it is not the reconnect job's own
     * cancellation, which the job's checks see: it is a failure like any other.
     *
     * @return false when the resumed session could not be synchronized.
     */
    private fun resyncResumedSession(): Boolean {
        return try {
            listener?.onSignalConnected(true)
            true
        } catch (e: Exception) {
            reportContainedFailure(RESUME_FAILURE_SITE, e) { "Could not resynchronize the resumed session, retrying." }
            false
        }
    }

    /**
     * The work that follows a successful reconnect, such as republishing. A failure there is reported
     * and ends it: the connection is up, and whatever did not republish stays parked for the next
     * reconnect or switch. A CancellationException while the reconnect job is not cancelled is such
     * a failure too.
     */
    private suspend fun completeReconnect(isFullReconnect: Boolean) {
        try {
            listener?.onPostReconnect(isFullReconnect)
        } catch (e: CancellationException) {
            currentCoroutineContext().ensureActive()
            reportContainedFailure(POST_RECONNECT_FAILURE_SITE, e) { "Post-reconnect work was cancelled; keeping the connection." }
        } catch (e: Exception) {
            reportContainedFailure(POST_RECONNECT_FAILURE_SITE, e) { "Post-reconnect work failed; keeping the connection." }
        }
    }

    /**
     * Asks the app's [policy] for the next retry delay. A policy that throws counts as giving up:
     * the exception would otherwise end the reconnect job, and with it the app. The policy does not
     * suspend, so a CancellationException out of it is not the job's own cancellation either, and
     * counts as giving up too.
     */
    private fun nextRetryDelay(policy: ReconnectPolicy, context: ReconnectContext): Duration? {
        return try {
            policy.getNextRetryDelay(context)
        } catch (e: Exception) {
            reportContainedFailure(RECONNECT_POLICY_FAILURE_SITE, e) { "Reconnect policy failed, giving up reconnecting." }
            null
        }
    }

    /**
     * The open session's scope, for tests that need a coroutine of a given session.
     */
    @VisibleForTesting
    internal fun sessionScopeForTest(): CoroutineScope = coroutineScope

    internal fun negotiatePublisher() {
        // Mark intent to publish before checking Signal state so reconnect() can
        // re-trigger negotiation even if the first attempt occurs before Signal connects.
        hasPublished = true

        if (!client.isConnected) {
            return
        }

        coroutineScope.launch(CoroutineName("RTCEngine.negotiate")) {
            negotiatePublisherMutex.withLock {
                publisher?.negotiate?.invoke(getPublisherOfferConstraints())
            }
        }
    }

    @CheckResult
    internal suspend fun sendData(dataPacket: LivekitModels.DataPacket): Result<Unit> {
        try {
            ensurePublisherConnected(dataPacket.kind)
        } catch (e: Exception) {
            e.rethrowIfCancellationSignal()
            return Result.failure(e)
        }

        fun sendDataImpl(dataPacket: LivekitModels.DataPacket): Result<Unit> {
            try {
                // Redeclare to make variable
                var dataPacket = dataPacket

                val e2EEManager = e2EEManager
                val dataEncryptionEnabled = e2EEManager?.isDataChannelEncryptionEnabled() ?: false
                if (dataEncryptionEnabled && e2EEManager != null) {
                    val encryptedPacketPayload = dataPacket.asEncryptedPacketPayload()
                    if (encryptedPacketPayload != null) {
                        val encryptedData = e2EEManager.encrypt(encryptedPacketPayload.toByteArray())
                        if (encryptedData != null) {
                            dataPacket = with(dataPacket.toBuilder()) {
                                encryptedPacket = with(LivekitModels.EncryptedPacket.newBuilder()) {
                                    encryptedValue = ByteString.copyFrom(encryptedData.payload)
                                    iv = ByteString.copyFrom(encryptedData.iv)
                                    keyIndex = encryptedData.keyIndex
                                    encryptionType = LivekitModels.Encryption.Type.GCM
                                    build()
                                }
                                build()
                            }
                        }
                    }
                }

                val isReliable = dataPacket.kind == LivekitModels.DataPacket.Kind.RELIABLE
                if (isReliable) {
                    dataPacket = dataPacket.toBuilder()
                        .setSequence(reliableDataSequence)
                        .build()
                }

                val packetBytes = dataPacket.toByteArray()

                if (packetBytes.size > MAX_DATA_PACKET_SIZE) {
                    return Result.failure(IllegalArgumentException("packet size (${packetBytes.size}) exceeds the max size (${MAX_DATA_PACKET_SIZE})"))
                }

                if (isReliable && this.connectionState == ConnectionState.RECONNECTING) {
                    reliableMessageBuffer.queue(DataPacketItem(ByteBuffer.wrap(packetBytes), dataPacket.sequence))
                    reliableDataSequence++
                    return Result.success(Unit)
                }
                val buf = DataChannel.Buffer(
                    ByteBuffer.wrap(packetBytes),
                    true,
                )
                val channel = dataChannelForKind(dataPacket.kind)
                    ?: throw RoomException.ConnectException("channel not established for ${dataPacket.kind.name}")

                if (!channel.send(buf)) {
                    return Result.failure(
                        RoomException.ConnectException("failed to send data packet for ${dataPacket.kind.name}"),
                    )
                }

                if (isReliable) {
                    // Wrap a fresh ByteBuffer so the queued item's position stays at 0; the
                    // ByteBuffer just sent has been drained by DataChannel.send.
                    reliableMessageBuffer.queue(DataPacketItem(ByteBuffer.wrap(packetBytes), dataPacket.sequence))
                    reliableDataSequence++
                }
            } catch (e: Exception) {
                e.rethrowIfCancellationSignal()
                return Result.failure(e)
            }
            return Result.success(Unit)
        }

        if (dataPacket.kind == LivekitModels.DataPacket.Kind.RELIABLE) {
            synchronized(reliableStateLock) {
                return sendDataImpl(dataPacket)
            }
        } else {
            return sendDataImpl(dataPacket)
        }
    }

    /**
     * Replays the reliable data the server did not receive before a resume.
     *
     * @return a failure when the replay could not complete, the engine closing included; the items
     * that were not replayed stay buffered for the next resume.
     */
    internal suspend fun resendReliableMessagesForResume(lastMessageSeq: Int): Result<Unit> {
        try {
            ensurePublisherConnected(LivekitModels.DataPacket.Kind.RELIABLE)
        } catch (e: Exception) {
            e.rethrowIfCancellationSignal()
            return Result.failure(e)
        }
        val channel = dataChannelForKind(LivekitModels.DataPacket.Kind.RELIABLE)
            ?: return Result.failure(NullPointerException("reliable channel not established!"))

        synchronized(reliableStateLock) {
            reliableMessageBuffer.popToSequence(lastMessageSeq)
            for (item in reliableMessageBuffer.getAll()) {
                if (isClosed) {
                    return Result.failure(RoomException.ConnectException("engine closed during reliable data replay"))
                }
                // Send a duplicate so the underlying buffer keeps position=0 and survives
                // multiple resume attempts. DataChannel.send drains the buffer's position to
                // its limit; without duplicate(), the second replay would send empty bytes.
                val sent = try {
                    channel.send(DataChannel.Buffer(item.data.duplicate(), true))
                } catch (e: Exception) {
                    e.rethrowIfCancellationSignal()
                    // A teardown released the channel under the replay.
                    return Result.failure(RoomException.ConnectException("reliable channel released during replay", e))
                }
                if (!sent) {
                    return Result.failure(
                        RoomException.ConnectException(
                            "failed to replay reliable data packet at sequence ${item.sequence}",
                        ),
                    )
                }
            }
        }

        return Result.success(Unit)
    }

    internal suspend fun waitForBufferStatusLow(kind: LivekitModels.DataPacket.Kind) {
        try {
            ensurePublisherConnected(kind)
        } catch (e: Exception) {
            e.rethrowIfCancellationSignal()
            return
        }
        val manager = dataChannelManagerForKind(kind) ?: return
        manager.waitForBufferedAmountLow(DATA_CHANNEL_LOW_THRESHOLD.toLong())
    }

    @Throws(exceptionClasses = [RoomException.ConnectException::class])
    private suspend fun ensurePublisherConnected(kind: LivekitModels.DataPacket.Kind) {
        if (!isSubscriberPrimary) {
            return
        }

        if (publisher == null) {
            throw RoomException.ConnectException("Publisher isn't setup yet! Is the room connected?")
        }

        if (publisher?.isConnected() != true &&
            publisher?.iceConnectionState() != PeerConnection.IceConnectionState.CHECKING
        ) {
            // start negotiation
            this.negotiatePublisher()
        }

        // Ensure data channel exists
        dataChannelForKind(kind) ?: throw RoomException.ConnectException("Publisher data channel not established for ${kind.name}; is the room connected?")

        val channelManager = dataChannelManagerForKind(kind)
            ?: throw RoomException.ConnectException("Publisher data channel manager not established for ${kind.name}; is the room connected?")
        if (channelManager.state == DataChannel.State.OPEN) {
            return
        }

        // wait until publisher ICE connected
        val endTime = SystemClock.elapsedRealtime() + MAX_ICE_CONNECT_TIMEOUT_MS
        while (SystemClock.elapsedRealtime() < endTime) {
            if (publisher?.isConnected() == true &&
                channelManager.state == DataChannel.State.OPEN
            ) {
                return
            }
            delay(50)
        }

        throw RoomException.ConnectException(
            "could not establish publisher connection: publisher state: ${publisherObserver.connectionState}, channel state: ${channelManager.state}",
        )
    }

    private fun dataChannelManagerForKind(kind: LivekitModels.DataPacket.Kind): DataChannelManager? =
        when (kind) {
            LivekitModels.DataPacket.Kind.RELIABLE -> reliableDataChannelManager
            LivekitModels.DataPacket.Kind.LOSSY -> lossyDataChannelManager
            LivekitModels.DataPacket.Kind.UNRECOGNIZED -> throw IllegalArgumentException("Unknown data packet kind!")
        }

    private fun dataChannelForKind(kind: LivekitModels.DataPacket.Kind) =
        when (kind) {
            LivekitModels.DataPacket.Kind.RELIABLE -> reliableDataChannel
            LivekitModels.DataPacket.Kind.LOSSY -> lossyDataChannel
            LivekitModels.DataPacket.Kind.UNRECOGNIZED -> throw IllegalArgumentException("Unknown data packet kind!")
        }

    private fun getPublisherOfferConstraints(): MediaConstraints {
        return MediaConstraints().apply {
            with(mandatory) {
                add(
                    MediaConstraints.KeyValuePair(
                        MediaConstraintKeys.OFFER_TO_RECV_AUDIO,
                        MediaConstraintKeys.FALSE,
                    ),
                )
                add(
                    MediaConstraints.KeyValuePair(
                        MediaConstraintKeys.OFFER_TO_RECV_VIDEO,
                        MediaConstraintKeys.FALSE,
                    ),
                )
                if (connectionState == ConnectionState.RECONNECTING || connectionState == ConnectionState.RESUMING) {
                    add(
                        MediaConstraints.KeyValuePair(
                            MediaConstraintKeys.ICE_RESTART,
                            MediaConstraintKeys.TRUE,
                        ),
                    )
                }
            }
        }
    }

    private fun makeRTCConfig(
        serverResponse: Either<JoinResponse, ReconnectResponse>,
        connectOptions: ConnectOptions,
    ): RTCConfiguration {
        // Convert protobuf ice servers
        val serverIceServers = run {
            val servers = mutableListOf<PeerConnection.IceServer>()
            val responseServers = when (serverResponse) {
                is Either.Left -> serverResponse.value.iceServersList
                is Either.Right -> serverResponse.value.iceServersList
            }
            for (serverInfo in responseServers) {
                servers.add(serverInfo.toWebrtc())
            }

            if (servers.isEmpty()) {
                servers.addAll(SignalClient.DEFAULT_ICE_SERVERS)
            }
            servers
        }

        val rtcConfig = connectOptions.rtcConfig?.copy()?.apply {
            val mergedServers = iceServers.toMutableList()
            connectOptions.iceServers?.forEach { server ->
                if (!mergedServers.contains(server)) {
                    mergedServers.add(server)
                }
            }

            // Only use server-provided servers if user doesn't provide any.
            if (mergedServers.isEmpty()) {
                mergedServers.addAll(serverIceServers)
            }

            iceServers = mergedServers
            sdpSemantics = PeerConnection.SdpSemantics.UNIFIED_PLAN
            continualGatheringPolicy =
                PeerConnection.ContinualGatheringPolicy.GATHER_CONTINUALLY
        }
            ?: RTCConfiguration(serverIceServers).apply {
                sdpSemantics = PeerConnection.SdpSemantics.UNIFIED_PLAN
                continualGatheringPolicy =
                    PeerConnection.ContinualGatheringPolicy.GATHER_CONTINUALLY
            }

        val clientConfig = when (serverResponse) {
            is Either.Left -> {
                if (serverResponse.value.hasClientConfiguration()) {
                    serverResponse.value.clientConfiguration
                } else {
                    null
                }
            }

            is Either.Right -> {
                if (serverResponse.value.hasClientConfiguration()) {
                    serverResponse.value.clientConfiguration
                } else {
                    null
                }
            }
        }
        if (clientConfig != null) {
            if (clientConfig.forceRelay == LivekitModels.ClientConfigSetting.ENABLED) {
                rtcConfig.iceTransportsType = PeerConnection.IceTransportsType.RELAY
            }
        }

        return rtcConfig
    }

    internal interface Listener {
        fun onEngineConnected()
        fun onEngineReconnected()
        fun onEngineReconnecting()
        fun onEngineResuming() {}
        fun onEngineResumed() {}

        /**
         * The engine ended a session by itself (a server Leave, a reconnect that gave up).
         *
         * @param sessionId the Room session it belonged to, as passed to [join] or
         * [switchSession]; null when unknown.
         */
        fun onEngineDisconnected(reason: DisconnectReason, sessionId: Long? = null)
        fun onFailToConnect(error: Throwable)
        fun onJoinResponse(response: JoinResponse)
        fun onAddTrack(receiver: RtpReceiver, track: MediaStreamTrack, streams: Array<out MediaStream>)
        fun onUpdateParticipants(updates: List<LivekitModels.ParticipantInfo>)
        fun onActiveSpeakersUpdate(speakers: List<LivekitModels.SpeakerInfo>)
        fun onRemoteMuteChanged(trackSid: String, muted: Boolean)
        fun onRoomUpdate(update: LivekitModels.Room)
        fun onConnectionQuality(updates: List<LivekitRtc.ConnectionQualityInfo>)
        fun onSpeakersChanged(speakers: List<LivekitModels.SpeakerInfo>)
        fun onUserPacket(packet: LivekitModels.UserPacket, kind: LivekitModels.DataPacket.Kind, encryptionType: LivekitModels.Encryption.Type)
        fun onStreamStateUpdate(streamStates: List<LivekitRtc.StreamStateInfo>)
        fun onSubscribedQualityUpdate(subscribedQualityUpdate: LivekitRtc.SubscribedQualityUpdate)
        fun onSubscriptionPermissionUpdate(subscriptionPermissionUpdate: LivekitRtc.SubscriptionPermissionUpdate)
        fun onSubscriptionError(subscriptionResponse: LivekitRtc.SubscriptionResponse)
        fun onSignalConnected(isResume: Boolean)

        /**
         * The session's transport (signal connection, peer connections, data channels) is about to
         * be torn down, by [close] or by a full reconnect: stop your own users of it, such as stats
         * polling, and wait for them if needed, bounded. Called on the tearing-down thread before
         * anything is released: in [close] once the session's coroutines are drained, in a full
         * reconnect before its drain, unless its session has ended by then.
         *
         * [close] calls it under the session lock, possibly under Room.stateLock on the same thread:
         * implementations take no other SDK lock, never call into the engine and never wait for a
         * teardown, and any wait they do is bounded.
         */
        fun onTransportClosing() {}
        fun onFullReconnecting()
        suspend fun onPostReconnect(isFullReconnect: Boolean)
        fun onLocalTrackUnpublished(trackUnpublished: LivekitRtc.TrackUnpublishedResponse)
        fun onTranscriptionReceived(transcription: LivekitModels.Transcription)
        fun onLocalTrackSubscribed(trackSubscribed: LivekitRtc.TrackSubscribed)
        fun onRpcPacketReceived(dp: LivekitModels.DataPacket)
        fun onDataStreamPacket(dp: LivekitModels.DataPacket, encryptionType: LivekitModels.Encryption.Type)
    }

    companion object {

        /**
         * @suppress
         */
        @VisibleForTesting
        const val RELIABLE_DATA_CHANNEL_LABEL = "_reliable"

        /**
         * @suppress
         */
        @VisibleForTesting
        const val LOSSY_DATA_CHANNEL_LABEL = "_lossy"
        internal const val TARGET_DATA_PACKET_SIZE = 15 * 1024 // 15 KB

        /**
         * Corresponds to the max-message-size in SDP. Attempting to send packets
         * over this size will cause the data channel to close, so this must be enforced
         * within the SDK. Note that [DataChannel.send] will still report true
         * even if a huge packet is sent, so it's not a usable signal.
         *
         * TODO: get max-message-size from SDP or equivalent from libwebrtc.
         */
        internal const val MAX_DATA_PACKET_SIZE = 64 * 1024 - 1 // 64 KB
        private const val MAX_RECONNECT_RETRIES = 30
        private const val MAX_RECONNECT_TIMEOUT = 60 * 1000
        private const val MAX_ICE_CONNECT_TIMEOUT_MS = 20000
        private val TEARDOWN_DRAIN_TIMEOUT = 1.seconds

        /** How often the reconnect job, giving up, retries the session lock held by another close(). */
        private val SELF_CLOSE_POLL_NANOS = TimeUnit.MILLISECONDS.toNanos(5)

        /** The session scope's name in failure reports and logs. */
        private const val SESSION_SCOPE_NAME = "RTCEngine"

        /** The name under which failures of ending a failed session are reported and logged. */
        private const val FAILURE_SCOPE_NAME = "RTCEngine.failure"

        /** Where a failed step of a session teardown is reported. */
        private const val TEARDOWN_FAILURE_SITE = "RTCEngine.teardown"

        /** Where a failure of the app's [ReconnectPolicy] is reported. */
        private const val RECONNECT_POLICY_FAILURE_SITE = "RTCEngine.reconnectPolicy"

        /** Where a resumed session that could not be synchronized is reported. */
        private const val RESUME_FAILURE_SITE = "RTCEngine.resume"

        /** Where failed work after a successful reconnect is reported. */
        private const val POST_RECONNECT_FAILURE_SITE = "RTCEngine.postReconnect"

        /** Where a failed report of a reconnect that gave up is reported. */
        private const val GIVE_UP_FAILURE_SITE = "RTCEngine.giveUp"

        private const val DATA_CHANNEL_LOW_THRESHOLD = 2 * 1024 * 1024 // 2 MB

        private val RELIABLE_RECEIVE_STATE_TTL_MS = 30.seconds
        private val RELIABLE_RETRY_AMOUNT = (DATA_CHANNEL_LOW_THRESHOLD * 1.25).toLong()

        internal val CONN_CONSTRAINTS = MediaConstraints().apply {
            with(optional) {
                add(MediaConstraints.KeyValuePair("DtlsSrtpKeyAgreement", "true"))
            }
        }
    }

    // ---------------------------------- SignalClient.Listener --------------------------------------//

    override fun onServerAnswer(sessionDescription: SessionDescription, offerId: Int) {
        LKLog.v { "received server answer: ${sessionDescription.type}, ${runBlocking { publisher?.signalingState() }}" }
        coroutineScope.launch(CoroutineName("RTCEngine.answer")) {
            when (val outcome = publisher?.setRemoteDescription(sessionDescription, offerId).nullSafe()) {
                is Either.Left -> {
                    // do nothing.
                }

                is Either.Right -> {
                    LKLog.e { "error setting remote description for answer: ${outcome.value} " }
                }
            }
        }
    }

    override fun onServerOffer(sessionDescription: SessionDescription, offerId: Int) {
        LKLog.v { "received server offer: ${sessionDescription.type}, ${runBlocking { publisher?.signalingState() }}" }
        coroutineScope.launch(CoroutineName("RTCEngine.offer")) {
            run {
                when (val outcome = subscriber?.setRemoteDescription(sessionDescription, offerId).nullSafe()) {
                    is Either.Right -> {
                        LKLog.e { "error setting remote description for offer: ${outcome.value} " }
                        return@launch
                    }

                    else -> {}
                }
            }

            if (isClosed) {
                return@launch
            }

            val answer = run {
                when (val outcome = subscriber?.withPeerConnection { createAnswer(MediaConstraints()) }.nullSafe()) {
                    is Either.Left -> outcome.value
                    is Either.Right -> {
                        LKLog.e { "error creating answer: ${outcome.value}" }
                        return@launch
                    }
                }
            }

            if (isClosed) {
                return@launch
            }

            run<Unit> {
                when (val outcome = subscriber?.withPeerConnection { setLocalDescription(answer) }.nullSafe()) {
                    is Either.Left -> Unit
                    is Either.Right -> {
                        LKLog.e { "error setting local description for answer: ${outcome.value}" }
                        return@launch
                    }
                }
            }

            if (isClosed) {
                return@launch
            }
            client.sendAnswer(answer, offerId)
        }
    }

    override fun onTrickle(candidate: IceCandidate, target: LivekitRtc.SignalTarget) {
        LKLog.v { "received ice candidate from peer: $candidate, $target" }
        when (target) {
            LivekitRtc.SignalTarget.PUBLISHER -> {
                publisher?.addIceCandidate(candidate)
                    ?: LKLog.w { "received candidate for publisher when we don't have one. ignoring." }
            }

            LivekitRtc.SignalTarget.SUBSCRIBER -> {
                subscriber?.addIceCandidate(candidate)
                    ?: LKLog.w { "received candidate for subscriber when we don't have one. ignoring." }
            }

            else -> LKLog.i { "unknown ice candidate target?" }
        }
    }

    override fun onLocalTrackPublished(response: LivekitRtc.TrackPublishedResponse) {
        val cid = response.cid ?: run {
            LKLog.e { "local track published with null cid?" }
            return
        }

        val track = response.track
        if (track == null) {
            LKLog.d { "local track published with null track info?" }
        }

        LKLog.v { "local track published $cid" }
        val cont = synchronized(pendingTrackResolvers) {
            pendingTrackResolvers.remove(cid)
        }
        if (cont == null) {
            LKLog.d { "missing track resolver for: $cid" }
            return
        }
        cont.resume(response.track)
    }

    override fun onLocalTrackSubscribed(trackSubscribed: LivekitRtc.TrackSubscribed) {
        listener?.onLocalTrackSubscribed(trackSubscribed)
    }

    override fun onParticipantUpdate(updates: List<LivekitModels.ParticipantInfo>) {
        listener?.onUpdateParticipants(updates)
    }

    override fun onSpeakersChanged(speakers: List<LivekitModels.SpeakerInfo>) {
        listener?.onSpeakersChanged(speakers)
    }

    override fun onClose(reason: String, code: Int) {
        LKLog.i { "received close event: $reason, code: $code" }
        endSignalSession()
        abortPendingPublishTracks()
        reconnect()
    }

    override fun onRemoteMuteChanged(trackSid: String, muted: Boolean) {
        listener?.onRemoteMuteChanged(trackSid, muted)
    }

    override fun onRoomUpdate(update: LivekitModels.Room) {
        listener?.onRoomUpdate(update)
    }

    override fun onConnectionQuality(updates: List<LivekitRtc.ConnectionQualityInfo>) {
        listener?.onConnectionQuality(updates)
    }

    override fun onLeave(leave: LeaveRequest) {
        LKLog.d { "leave request received: reason = ${leave.reason.name}" }

        endSignalSession()
        abortPendingPublishTracks()

        if (leave.hasRegions()) {
            regionUrlProvider?.setServerReportedRegions(RegionSettings.fromProto(leave.regions))
        }

        when {
            leave.action == LeaveRequest.Action.RESUME -> {
                // resume will be triggered on close.
                // TODO: trigger immediately.
                fullReconnectOnNext = false
            }

            leave.action == LeaveRequest.Action.RECONNECT ||
                // canReconnect is deprecated protocol version >= 13
                leave.canReconnect -> {
                // resume will be triggered on close.
                // TODO: trigger immediately.
                fullReconnectOnNext = true
            }

            else -> {
                val disconnectReason = leave.reason.convert()
                // An engine that is already closed is being torn down or switched by someone
                // else; a late Leave from the session it is leaving must not disconnect them.
                val closed = closeSession("Normal Closure") ?: return
                // The session is closed either way. A failed report must not reach whatever
                // delivered the Leave: the signal collector, or OkHttp's reader thread.
                try {
                    listener?.onEngineDisconnected(disconnectReason, closed.ownerSessionId)
                } catch (e: Exception) {
                    reportContainedFailure("RTCEngine.onLeave", e) { "Failed to report the server's Leave." }
                }
            }
        }
    }

    // Signal error
    override fun onError(error: Throwable) {
        if (connectionState == ConnectionState.CONNECTING) {
            listener?.onFailToConnect(error)
        }
    }

    override fun onStreamStateUpdate(streamStates: List<LivekitRtc.StreamStateInfo>) {
        listener?.onStreamStateUpdate(streamStates)
    }

    override fun onSubscribedQualityUpdate(subscribedQualityUpdate: LivekitRtc.SubscribedQualityUpdate) {
        listener?.onSubscribedQualityUpdate(subscribedQualityUpdate)
    }

    override fun onSubscriptionPermissionUpdate(subscriptionPermissionUpdate: LivekitRtc.SubscriptionPermissionUpdate) {
        listener?.onSubscriptionPermissionUpdate(subscriptionPermissionUpdate)
    }

    override fun onSubscriptionError(subscriptionResponse: LivekitRtc.SubscriptionResponse) {
        listener?.onSubscriptionError(subscriptionResponse)
    }

    override fun onRefreshToken(token: String) {
        sessionToken = token
        regionUrlProvider?.token = token
    }

    override fun onLocalTrackUnpublished(trackUnpublished: LivekitRtc.TrackUnpublishedResponse) {
        listener?.onLocalTrackUnpublished(trackUnpublished)
    }

    // --------------------------------- DataChannel.Observer ------------------------------------//

    fun onBufferedAmountChange(dataChannel: DataChannel, previousAmount: Long) {
    }

    fun onStateChange(dataChannel: DataChannel) {
    }

    fun onMessage(dataChannel: DataChannel, buffer: DataChannel.Buffer?) {
        if (buffer == null) {
            return
        }
        var dp = try {
            LivekitModels.DataPacket.parseFrom(ByteString.copyFrom(buffer.data))
        } catch (e: InvalidProtocolBufferException) {
            LKLog.w(e) { "Failed to parse data packet, dropping." }
            return
        }

        if (dp.sequence > 0 && dp.participantSid.isNotEmpty()) {
            synchronized(reliableStateLock) {
                val lastSeq = reliableReceivedState[dp.participantSid]
                if (lastSeq != null && dp.sequence <= lastSeq) {
                    // ignore duplicate or out-of-order packets in reliable channel
                    return
                }
                this.reliableReceivedState[dp.participantSid] = dp.sequence
            }
        }

        // Always decrypt if able, to allow for backward compatibility.
        val dataPacketCryptor = dataPacketCryptorManager
        var encryptionType = LivekitModels.Encryption.Type.NONE
        if (dp.hasEncryptedPacket() && dataPacketCryptor != null) {
            val encryptedPacket = EncryptedPacket(
                dp.encryptedPacket.encryptedValue.toByteArray(),
                dp.encryptedPacket.iv.toByteArray(),
                dp.encryptedPacket.keyIndex,
            )
            encryptionType = dp.encryptedPacket.encryptionType

            val decryptedData = dataPacketCryptor.decrypt(Participant.Identity(dp.participantIdentity), encryptedPacket)
            if (decryptedData == null) {
                LKLog.i { "Failed to decrypt data packet." }
                return
            }
            val payload = try {
                LivekitModels.EncryptedPacketPayload.parseFrom(decryptedData)
            } catch (e: InvalidProtocolBufferException) {
                LKLog.w(e) { "Failed to parse decrypted data packet, dropping." }
                return
            }

            dp = with(dp.toBuilder()) {
                setFromEncryptedPayload(payload)
                build()
            }
        }

        when (dp.valueCase) {
            LivekitModels.DataPacket.ValueCase.SPEAKER -> {
                listener?.onActiveSpeakersUpdate(dp.speaker.speakersList)
            }

            LivekitModels.DataPacket.ValueCase.USER -> {
                listener?.onUserPacket(dp.user, dp.kind, encryptionType)
            }

            LivekitModels.DataPacket.ValueCase.SIP_DTMF -> {
                // TODO
            }

            LivekitModels.DataPacket.ValueCase.TRANSCRIPTION -> {
                listener?.onTranscriptionReceived(dp.transcription)
            }

            LivekitModels.DataPacket.ValueCase.METRICS -> {
                // TODO
            }

            LivekitModels.DataPacket.ValueCase.CHAT_MESSAGE -> {
                // TODO
            }

            LivekitModels.DataPacket.ValueCase.RPC_REQUEST,
            LivekitModels.DataPacket.ValueCase.RPC_ACK,
            LivekitModels.DataPacket.ValueCase.RPC_RESPONSE,
            -> {
                listener?.onRpcPacketReceived(dp)
            }

            LivekitModels.DataPacket.ValueCase.STREAM_HEADER,
            LivekitModels.DataPacket.ValueCase.STREAM_CHUNK,
            LivekitModels.DataPacket.ValueCase.STREAM_TRAILER,
            -> {
                listener?.onDataStreamPacket(dp, encryptionType)
            }

            LivekitModels.DataPacket.ValueCase.ENCRYPTED_PACKET -> {
                // should be handled above.
            }

            LivekitModels.DataPacket.ValueCase.VALUE_NOT_SET,
            null,
            -> {
                LKLog.v { "invalid value for data packet" }
            }
        }
    }

    private inner class DataChannelObserver(val dataChannel: DataChannel) : DataChannel.Observer {
        override fun onBufferedAmountChange(p0: Long) {
            this@RTCEngine.onBufferedAmountChange(dataChannel, p0)
        }

        override fun onStateChange() {
            this@RTCEngine.onStateChange(dataChannel)
        }

        override fun onMessage(p0: DataChannel.Buffer) {
            this@RTCEngine.onMessage(dataChannel, p0)
        }
    }

    fun sendSyncState(
        subscription: LivekitRtc.UpdateSubscription,
        publishedTracks: List<LivekitRtc.TrackPublishedResponse>,
    ) {
        var answer: LivekitRtc.SessionDescription? = null
        var offer: LivekitRtc.SessionDescription? = null
        runBlocking {
            subscriber?.withPeerConnection {
                answer = localDescription?.toProtoSessionDescription()
                offer = remoteDescription?.toProtoSessionDescription()
            }
        }

        // On the RTC thread, where a teardown releases the channels: none can go away while read.
        val dataChannelInfos = executeBlockingOnRTCThread(rtcThreadToken) {
            if (isClosed) {
                return@executeBlockingOnRTCThread emptyList()
            }
            listOfNotNull(reliableDataChannelManager, lossyDataChannelManager)
                .filterNot { it.disposed }
                .mapNotNull { it.dataChannel.toDataChannelInfoOrNull() }
        } ?: emptyList()

        val dataChannelReceiveStates = synchronized(reliableStateLock) {
            this.reliableReceivedState.map { (participantSid, sequence) ->
                with(LivekitRtc.DataChannelReceiveState.newBuilder()) {
                    publisherSid = participantSid
                    lastSeq = sequence
                    build()
                }
            }
        }

        val syncState = with(LivekitRtc.SyncState.newBuilder()) {
            if (answer != null) {
                setAnswer(answer)
            }
            if (offer != null) {
                setOffer(offer)
            }
            setSubscription(subscription)
            addAllPublishTracks(publishedTracks)
            addAllDataChannels(dataChannelInfos)
            addAllDatachannelReceiveStates(dataChannelReceiveStates)
            build()
        }

        client.sendSyncState(syncState)
    }

    fun getPublisherRTCStats(callback: RTCStatsCollectorCallback) {
        runBlocking {
            publisher?.requestStats(callback) { getStats(it) }
                ?: callback.onStatsDelivered(RTCStatsReport(0, emptyMap()))
        }
    }

    fun getSubscriberRTCStats(callback: RTCStatsCollectorCallback) {
        runBlocking {
            subscriber?.requestStats(callback) { getStats(it) }
                ?: callback.onStatsDelivered(RTCStatsReport(0, emptyMap()))
        }
    }

    fun createStatsGetter(sender: RtpSender): RTCStatsGetter {
        val p = publisher
        return { statsCallback: RTCStatsCollectorCallback ->
            runBlocking {
                p?.requestStats(statsCallback) { getStats(sender, it) }
                    ?: statsCallback.onStatsDelivered(RTCStatsReport(0, emptyMap()))
            }
        }
    }

    fun createStatsGetter(receiver: RtpReceiver): RTCStatsGetter {
        val p = subscriber
        return { statsCallback: RTCStatsCollectorCallback ->
            runBlocking {
                p?.requestStats(statsCallback) { getStats(receiver, it) }
                    ?: statsCallback.onStatsDelivered(RTCStatsReport(0, emptyMap()))
            }
        }
    }

    internal fun registerTrackBitrateInfo(cid: String, trackBitrateInfo: TrackBitrateInfo) {
        publisher?.registerTrackBitrateInfo(cid, trackBitrateInfo)
    }

    /**
     * Removes the publisher's senders of the local track whose recorded id is [rtcTrackId]. Takes
     * the id rather than the track, which the app may have disposed by now. A failure is logged:
     * the unpublish that calls this must not stop half way.
     */
    internal fun removeTrack(rtcTrackId: String) {
        try {
            runBlocking {
                publisher?.withPeerConnection {
                    for (sender in this.senders) {
                        // The sender's own wrapper, alive as long as this peer connection, which is
                        // disposed on this thread only.
                        if (sender.track()?.id() == rtcTrackId) {
                            this@withPeerConnection.removeTrack(sender)
                        }
                    }
                }
            }
        } catch (e: Exception) {
            // Not rethrown even when it is a cancellation: this runBlocking has no parent, so a
            // cancellation coming out of it is never the caller's own.
            LKLog.w(e) { "Failed to remove track $rtcTrackId from the publisher, skipping." }
        }
    }

    internal fun stopTransceivers(transceivers: List<RtpTransceiver>) {
        if (transceivers.isEmpty()) {
            return
        }
        runBlocking {
            publisher?.withPeerConnection {
                for (transceiver in transceivers) {
                    // The transceiver wrappers are transient and may have been invalidated by an
                    // intervening getTransceivers()/getSenders() call (see PeerConnectionResource),
                    // in which case any use throws IllegalStateException. Skipping is safe — the
                    // native transceiver is released when the peer connection closes — and this
                    // runs on teardown paths (e.g. Room cleanup) which must never throw.
                    try {
                        if (!transceiver.isStopped) {
                            transceiver.stopInternal()
                        }
                    } catch (e: Exception) {
                        LKLog.w(e) { "Failed to stop transceiver, skipping." }
                    }
                }
            }
        }
    }

    /**
     * Detaches a sender transceiver whose publish attempt produced no publication.
     *
     * A publish fails most often because the signal connection died, and that same failure
     * starts a reconnect which renegotiates this peer connection. Mutating its senders and
     * transceivers alongside that negotiation races it, so the rollback is skipped unless the
     * publisher is connected and idle. The sender retains its signal session state so an aborted
     * publish cannot mutate the same publisher after a soft reconnect.
     *
     * @param stopTransceiver releases the transceiver and its SDP m-section for reuse. Reserved
     * for video, matching the teardown an unpublish performs.
     * @return whether the sender was detached, so the track can drop its reference to it.
     */
    internal fun rollbackSenderTransceiver(
        senderTransceiver: SenderTransceiverHandle,
        stopTransceiver: Boolean,
    ): Boolean {
        val publisher = senderTransceiver.publisher
        return runBlocking {
            publisher.withPeerConnection {
                val sessionState = signalSessionState
                val publisherIsIdle = this@RTCEngine.publisher === publisher &&
                    connectionState == ConnectionState.CONNECTED &&
                    reconnectingJob?.isActive != true &&
                    senderTransceiver.signalSessionState === sessionState &&
                    !sessionState.ended
                if (!publisherIsIdle) {
                    return@withPeerConnection false
                }
                val transceiver = senderTransceiver.transceiver
                removeTrack(transceiver.sender)
                if (stopTransceiver && !transceiver.isStopped) {
                    transceiver.stopInternal()
                }
                true
            } ?: false
        }
    }

    @VisibleForTesting
    fun getPublisherPeerConnection() =
        publisher!!.peerConnection

    @VisibleForTesting
    fun getSubscriberPeerConnection() =
        subscriber!!.peerConnection
}

/**
 * Identity of one signal session, replaced at every session boundary.
 *
 * [ended] distinguishes a session that is finishing from one that is serving, for work that
 * starts after the boundary and would otherwise match the current identity.
 */
internal class SignalSessionState(
    val ended: Boolean,
)

internal class SenderTransceiverHandle(
    internal val publisher: PeerConnectionTransport,
    internal val transceiver: RtpTransceiver,
    internal val signalSessionState: SignalSessionState,
)

/**
 * The channel's id and label for a SyncState, or null when it was released underneath the caller
 * by a path that bypasses its manager. Call on the RTC thread.
 */
private fun DataChannel.toDataChannelInfoOrNull(): LivekitRtc.DataChannelInfo? {
    return try {
        LivekitRtc.DataChannelInfo.newBuilder()
            .setId(id())
            .setLabel(label())
            .build()
    } catch (e: IllegalStateException) {
        LKLog.d(e) { "Data channel released before the sync state was built, leaving it out." }
        null
    }
}

/**
 * @suppress
 */
enum class ReconnectType {
    DEFAULT,
    FORCE_SOFT_RECONNECT,
    FORCE_FULL_RECONNECT,
}

/**
 * @suppress
 */
fun LivekitRtc.ICEServer.toWebrtc(): PeerConnection.IceServer = PeerConnection.IceServer.builder(urlsList)
    .setUsername(username ?: "")
    .setPassword(credential ?: "")
    .setTlsAlpnProtocols(emptyList())
    .setTlsEllipticCurves(emptyList())
    .createIceServer()

typealias PeerConnectionStateListener = (PeerConnectionState) -> Unit

internal fun LivekitModels.DataPacket.asEncryptedPacketPayload(): LivekitModels.EncryptedPacketPayload? {
    return when (valueCase) {
        LivekitModels.DataPacket.ValueCase.USER -> {
            LivekitModels.EncryptedPacketPayload.newBuilder()
                .setUser(this.user)
                .build()
        }

        LivekitModels.DataPacket.ValueCase.RPC_REQUEST -> {
            LivekitModels.EncryptedPacketPayload.newBuilder()
                .setRpcRequest(this.rpcRequest)
                .build()
        }

        LivekitModels.DataPacket.ValueCase.RPC_ACK -> {
            LivekitModels.EncryptedPacketPayload.newBuilder()
                .setRpcAck(this.rpcAck)
                .build()
        }

        LivekitModels.DataPacket.ValueCase.RPC_RESPONSE -> {
            LivekitModels.EncryptedPacketPayload.newBuilder()
                .setRpcResponse(this.rpcResponse)
                .build()
        }

        LivekitModels.DataPacket.ValueCase.STREAM_HEADER -> {
            LivekitModels.EncryptedPacketPayload.newBuilder()
                .setStreamHeader(this.streamHeader)
                .build()
        }

        LivekitModels.DataPacket.ValueCase.STREAM_CHUNK -> {
            LivekitModels.EncryptedPacketPayload.newBuilder()
                .setStreamChunk(this.streamChunk)
                .build()
        }

        LivekitModels.DataPacket.ValueCase.STREAM_TRAILER -> {
            LivekitModels.EncryptedPacketPayload.newBuilder()
                .setStreamTrailer(this.streamTrailer)
                .build()
        }

        LivekitModels.DataPacket.ValueCase.CHAT_MESSAGE -> {
            LivekitModels.EncryptedPacketPayload.newBuilder()
                .setChatMessage(this.chatMessage)
                .build()
        }

        LivekitModels.DataPacket.ValueCase.METRICS,
        LivekitModels.DataPacket.ValueCase.SIP_DTMF,
        LivekitModels.DataPacket.ValueCase.SPEAKER,
        LivekitModels.DataPacket.ValueCase.ENCRYPTED_PACKET,
        LivekitModels.DataPacket.ValueCase.TRANSCRIPTION,
        LivekitModels.DataPacket.ValueCase.VALUE_NOT_SET,
        -> {
            null
        }
    }
}

internal fun LivekitModels.DataPacket.Builder.setFromEncryptedPayload(payload: LivekitModels.EncryptedPacketPayload) {
    when (payload.valueCase) {
        LivekitModels.EncryptedPacketPayload.ValueCase.USER -> {
            this.user = payload.user
        }

        LivekitModels.EncryptedPacketPayload.ValueCase.CHAT_MESSAGE -> {
            this.chatMessage = payload.chatMessage
        }

        LivekitModels.EncryptedPacketPayload.ValueCase.RPC_REQUEST -> {
            this.rpcRequest = payload.rpcRequest
        }

        LivekitModels.EncryptedPacketPayload.ValueCase.RPC_ACK -> {
            this.rpcAck = payload.rpcAck
        }

        LivekitModels.EncryptedPacketPayload.ValueCase.RPC_RESPONSE -> {
            this.rpcResponse = payload.rpcResponse
        }

        LivekitModels.EncryptedPacketPayload.ValueCase.STREAM_HEADER -> {
            this.streamHeader = payload.streamHeader
        }

        LivekitModels.EncryptedPacketPayload.ValueCase.STREAM_CHUNK -> {
            this.streamChunk = payload.streamChunk
        }

        LivekitModels.EncryptedPacketPayload.ValueCase.STREAM_TRAILER -> {
            this.streamTrailer = payload.streamTrailer
        }

        LivekitModels.EncryptedPacketPayload.ValueCase.VALUE_NOT_SET -> {
            // decryption likely failed
            LKLog.w { "Attempting to set from non-valid payload" }
        }
    }
}
