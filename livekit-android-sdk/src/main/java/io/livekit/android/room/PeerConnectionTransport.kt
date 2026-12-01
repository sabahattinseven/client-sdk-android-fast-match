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

import android.javax.sdp.MediaDescription
import android.javax.sdp.SdpFactory
import android.os.SystemClock
import androidx.annotation.VisibleForTesting
import dagger.assisted.Assisted
import dagger.assisted.AssistedFactory
import dagger.assisted.AssistedInject
import io.livekit.android.coroutines.sdkCoroutineScope
import io.livekit.android.dagger.InjectionNames
import io.livekit.android.room.util.MediaConstraintKeys
import io.livekit.android.room.util.StatsRequestGate
import io.livekit.android.room.util.createOffer
import io.livekit.android.room.util.findConstraint
import io.livekit.android.room.util.setLocalDescription
import io.livekit.android.room.util.setRemoteDescription
import io.livekit.android.util.Either
import io.livekit.android.util.LKLog
import io.livekit.android.util.TimeoutException
import io.livekit.android.util.debounce
import io.livekit.android.util.withDeadline
import io.livekit.android.webrtc.SdpExt
import io.livekit.android.webrtc.SdpFmtp
import io.livekit.android.webrtc.getExts
import io.livekit.android.webrtc.getFmtps
import io.livekit.android.webrtc.getMsid
import io.livekit.android.webrtc.getRtps
import io.livekit.android.webrtc.isConnected
import io.livekit.android.webrtc.peerconnection.RTCThreadToken
import io.livekit.android.webrtc.peerconnection.RTC_EXECUTOR_THREADNAME_PREFIX
import io.livekit.android.webrtc.peerconnection.executeBlockingOnRTCThread
import io.livekit.android.webrtc.peerconnection.launchBlockingOnRTCThread
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.cancel
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import livekit.org.webrtc.IceCandidate
import livekit.org.webrtc.MediaConstraints
import livekit.org.webrtc.PeerConnection
import livekit.org.webrtc.PeerConnection.RTCConfiguration
import livekit.org.webrtc.PeerConnection.SignalingState
import livekit.org.webrtc.PeerConnectionFactory
import livekit.org.webrtc.RTCStatsCollectorCallback
import livekit.org.webrtc.RTCStatsReport
import livekit.org.webrtc.RtpTransceiver
import livekit.org.webrtc.SessionDescription
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import javax.inject.Named
import kotlin.contracts.ExperimentalContracts
import kotlin.contracts.InvocationKind
import kotlin.contracts.contract
import kotlin.math.roundToLong
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds

/**
 * @suppress
 */
internal class PeerConnectionTransport
@AssistedInject
constructor(
    @Assisted config: RTCConfiguration,
    @Assisted pcObserver: PeerConnection.Observer,
    @Assisted private val listener: Listener?,
    @Named(InjectionNames.DISPATCHER_IO)
    private val ioDispatcher: CoroutineDispatcher,
    connectionFactory: PeerConnectionFactory,
    private val sdpFactory: SdpFactory,
    private val rtcThreadToken: RTCThreadToken,
) {
    private val coroutineScope = sdkCoroutineScope("PeerConnectionTransport", ioDispatcher)

    @VisibleForTesting
    internal val peerConnection: PeerConnection = executeBlockingOnRTCThread(rtcThreadToken) {
        connectionFactory.createPeerConnection(
            config,
            pcObserver,
        ) ?: throw IllegalStateException("peer connection creation failed?")
    }!!
    private val pendingCandidates = mutableListOf<IceCandidate>()
    private var restartingIce: Boolean = false

    private var renegotiate = false

    // Written by publishes, which run concurrently for audio and video, and read on the RTC
    // thread while an offer is munged.
    private val trackBitrates = ConcurrentHashMap<TrackBitrateInfoKey, TrackBitrateInfo>()

    // An offer that was set as the local description but not handed to the listener yet. Only
    // ever left set if the offer was interrupted in between; guarded by offerLock.
    private var unsentOffer: Pair<SessionDescription, Int>? = null

    // x-google-start-bitrate is a connection-level BWE hint in libwebrtc. Keep it
    // available through data-channel/audio-only offers and consume it only after a
    // local video m-section successfully gets the hint.
    private var hasAppliedVideoStartBitrate = false

    // When the connection attempt that created this transport began, and how long it took to
    // set up once the primary transport connected. computeTrackStartBitrate lowers the hint for
    // slow connections; until the setup completes, the time elapsed so far stands in for it.
    @Volatile
    private var connectStartedAtMs: Long? = null

    @Volatile
    private var connectionSetupTime: Duration? = null
    private var isClosed = AtomicBoolean(false)

    private val latestOfferId = AtomicInteger(0)

    // Stats requests whose native callback has not fired yet, see drainStats.
    private val statsGate = StatsRequestGate()

    interface Listener {
        fun onOffer(sd: SessionDescription, offerId: Int)
    }

    fun addIceCandidate(candidate: IceCandidate) {
        executeRTCIfNotClosed {
            if (peerConnection.remoteDescription != null && !restartingIce) {
                peerConnection.addIceCandidate(candidate)
            } else {
                pendingCandidates.add(candidate)
            }
        }
    }

    suspend fun <T> withPeerConnection(action: suspend PeerConnection.() -> T): T? {
        return launchRTCIfNotClosed {
            action(peerConnection)
        }
    }

    suspend fun setRemoteDescription(sd: SessionDescription, offerId: Int): Either<Unit, String?> {
        val result = launchRTCIfNotClosed {
            val currentOfferId = latestOfferId.get()
            if (sd.type == SessionDescription.Type.ANSWER && currentOfferId > 0 && offerId > 0 && currentOfferId > offerId) {
                return@launchRTCIfNotClosed Either.Right("Old offer, ignoring. Expected: $currentOfferId, actual: $offerId")
            }
            val result = peerConnection.setRemoteDescription(sd)
            if (result is Either.Left) {
                pendingCandidates.forEach { pending ->
                    peerConnection.addIceCandidate(pending)
                }
                pendingCandidates.clear()
                restartingIce = false
            }
            return@launchRTCIfNotClosed result
        } ?: Either.Right("PCT is closed.")

        if (this.renegotiate) {
            this.renegotiate = false
            this.createAndSendOffer()
        }

        return result
    }

    val negotiate = debounce<MediaConstraints?, Unit>(20, coroutineScope) {
        if (it != null) {
            createAndSendOffer(it)
        } else {
            createAndSendOffer()
        }
    }

    private val offerLock = Mutex()
    private suspend fun createAndSendOffer(constraints: MediaConstraints = MediaConstraints()) {
        offerLock.withLock {
            if (listener == null) {
                return
            }

            unsentOffer?.let { (sdp, id) ->
                // The peer connection is waiting for the answer to this offer, so nothing else
                // can be negotiated until it has gone out. The request being served gets its
                // own offer once that answer arrives.
                LKLog.w { "Sending offer $id that was applied locally but never sent." }
                unsentOffer = null
                renegotiate = true
                listener.onOffer(sdp, id)
                return
            }

            var offerId = -1
            var finalSdp: SessionDescription? = null

            // TODO: This is a potentially long lock hold. May need to break up.
            launchRTCIfNotClosed {
                val iceRestart =
                    constraints.findConstraint(MediaConstraintKeys.ICE_RESTART) == MediaConstraintKeys.TRUE
                if (iceRestart) {
                    LKLog.d { "restarting ice" }
                    restartingIce = true
                }

                if (peerConnection.signalingState() == SignalingState.HAVE_LOCAL_OFFER) {
                    // we're waiting for the peer to accept our offer, so we'll just wait
                    // the only exception to this is when ICE restart is needed
                    val curSd = peerConnection.remoteDescription
                    if (iceRestart && curSd != null) {
                        // TODO: handle when ICE restart is needed but we don't have a remote description
                        // the best thing to do is to recreate the peerconnection
                        peerConnection.setRemoteDescription(curSd)
                    } else {
                        renegotiate = true
                        return@launchRTCIfNotClosed
                    }
                }

                // actually negotiate

                // increase the offer id at the start to ensure the offer is always > 0
                // so that we can use 0 as a default value for legacy behavior
                // this may skip some ids, but is not an issue.
                offerId = latestOfferId.incrementAndGet()

                val sdpOffer = when (val outcome = peerConnection.createOffer(constraints)) {
                    is Either.Left -> outcome.value
                    is Either.Right -> {
                        LKLog.d { "error creating offer: ${outcome.value}" }
                        return@launchRTCIfNotClosed
                    }
                }

                if (isClosed()) {
                    return@launchRTCIfNotClosed
                }
                // Munge the sdp. A failure here must cost the munging, not the offer.
                var connectionStartBitrate: Long? = null

                @Suppress("TooGenericExceptionCaught")
                val mungedDescription = try {
                    val sdpDescription = sdpFactory.createSessionDescription(sdpOffer.description)

                    val mediaDescs = sdpDescription.getMediaDescriptions(true)
                        .filterIsInstance<MediaDescription>()
                    // The publisher PeerConnection may negotiate before any video is published
                    // (for example, data channel only or audio first). Those offers should not
                    // consume the video start hint. When the first video offer is created, use
                    // one connection-level value across all video m-sections so libwebrtc's
                    // last-writer-wins handling cannot depend on SDP m-section order.
                    val setupCompleted = connectionSetupTime != null
                    val connectionSetupTime = connectionSetupTimeForOffer()
                    connectionStartBitrate = if (!hasAppliedVideoStartBitrate) {
                        computeConnectionStartBitrate(mediaDescs, trackBitrates, connectionSetupTime)
                    } else {
                        null
                    }
                    if (connectionStartBitrate != null) {
                        LKLog.i {
                            "Applying x-google-start-bitrate=$connectionStartBitrate kbps " +
                                "(connection setup ${connectionSetupTime?.inWholeMilliseconds} ms" +
                                "${if (setupCompleted) "" else ", still connecting"})"
                        }
                    }
                    for (mediaDesc in mediaDescs) {
                        if (mediaDesc.media.mediaType == "audio") {
                            // TODO
                        } else if (mediaDesc.media.mediaType == "video") {
                            ensureVideoDDExtensionForSVC(mediaDesc)
                            ensureCodecBitrates(
                                mediaDesc,
                                trackBitrates = trackBitrates,
                                connectionStartBitrate = connectionStartBitrate,
                            )
                        }
                    }
                    sdpDescription.toString()
                } catch (e: Exception) {
                    LKLog.w(e) { "Could not munge the offer, sending it unmodified." }
                    connectionStartBitrate = null
                    sdpOffer.description
                }
                finalSdp = setMungedSdp(sdpOffer, mungedDescription)
                // setMungedSdp may fall back to the original SDP. Only mark the one-shot
                // hint as used after the SDP with the hint is accepted locally.
                if (connectionStartBitrate != null && finalSdp?.description == mungedDescription) {
                    hasAppliedVideoStartBitrate = true
                }
                if (peerConnection.signalingState() == SignalingState.HAVE_LOCAL_OFFER) {
                    unsentOffer = finalSdp?.let { it to offerId }
                }
            }

            finalSdp?.let { sdp ->
                unsentOffer = null
                val currentOfferId = latestOfferId.get()
                if (offerId < 0) {
                    LKLog.w { "createAndSendOffer: invalid offer id?" }
                    return
                }
                if (currentOfferId > offerId) {
                    LKLog.i { "createAndSendOffer: simultaneous offer attempt? current: $currentOfferId, offer attempt: $offerId" }
                    return
                }
                listener.onOffer(sdp, offerId)
            }
        }
    }

    private suspend fun setMungedSdp(sdp: SessionDescription, mungedDescription: String, remote: Boolean = false): SessionDescription {
        val mungedSdp = SessionDescription(sdp.type, mungedDescription)

        LKLog.v { "sdp type: ${sdp.type}\ndescription:\n${sdp.description}" }
        LKLog.v { "munged sdp type: ${mungedSdp.type}\ndescription:\n${mungedSdp.description}" }

        val mungedResult = launchRTCIfNotClosed {
            if (remote) {
                peerConnection.setRemoteDescription(mungedSdp)
            } else {
                peerConnection.setLocalDescription(mungedSdp)
            }
        } ?: Either.Right("PCT closed")

        val mungedErrorMessage = when (mungedResult) {
            is Either.Left -> {
                // munged sdp set successfully.
                return mungedSdp
            }

            is Either.Right -> {
                if (mungedResult.value.isNullOrBlank()) {
                    "unknown sdp error"
                } else {
                    mungedResult.value
                }
            }
        }

        // munged sdp setting failed
        LKLog.w {
            "setting munged sdp for " +
                "${if (remote) "remote" else "local"} description, " +
                "${mungedSdp.type} type failed, falling back to unmodified."
        }
        LKLog.w { "error: $mungedErrorMessage" }

        val result = launchRTCIfNotClosed {
            if (remote) {
                peerConnection.setRemoteDescription(sdp)
            } else {
                peerConnection.setLocalDescription(sdp)
            }
        } ?: Either.Right("PCT closed")

        if (result is Either.Right) {
            val errorMessage = if (result.value.isNullOrBlank()) {
                "unknown sdp error"
            } else {
                result.value
            }

            // sdp setting failed
            LKLog.w {
                "setting original sdp for " +
                    "${if (remote) "remote" else "local"} description, " +
                    "${sdp.type} type failed!"
            }
            LKLog.w { "error: $errorMessage" }
        }
        return sdp
    }

    fun prepareForIceRestart() {
        restartingIce = true
    }

    fun isClosed() = isClosed.get()

    fun closeBlocking() {
        runBlocking {
            close()
        }
    }

    suspend fun close() {
        launchRTCIfNotClosed {
            // For the paths that close without draining the stats requests first.
            statsGate.close()
            isClosed.set(true)
            peerConnection.dispose()
        }
        coroutineScope.cancel()
    }

    /**
     * Drops a debounced offer that has not started yet and waits (bounded) for one
     * already in flight to finish its native createOffer/setLocalDescription. Must
     * run before [close].
     *
     * Offers run in this transport's own scope, which the engine's teardown drain
     * does not cover, and their RTC-thread block releases the RTC thread while
     * awaiting each native callback — so [close] could otherwise dispose the peer
     * connection underneath a pending SDP operation, the network-thread SIGABRT the
     * engine drain exists to prevent. Unpublishing right before disconnecting (which
     * triggers renegotiation) hits this window on every call.
     *
     * Skips the wait on the RTC thread: the in-flight offer resumes there, so
     * waiting could only time out.
     */
    suspend fun drainPendingOffer(timeout: Duration) {
        coroutineScope.cancel()
        if (Thread.currentThread().name.startsWith(RTC_EXECUTOR_THREADNAME_PREFIX)) {
            return
        }
        try {
            withDeadline(timeout) {
                offerLock.withLock { }
            }
        } catch (e: TimeoutException) {
            LKLog.w(e) { "Timed out waiting for an in-flight offer to finish before teardown." }
        }
    }

    /**
     * Requests stats through [request], tracking the request until its callback fires. Delivers
     * an empty report instead once the transport is closing or closed, or when the request cannot
     * be issued.
     */
    suspend fun requestStats(
        callback: RTCStatsCollectorCallback,
        request: PeerConnection.(RTCStatsCollectorCallback) -> Unit,
    ) {
        val issued = launchRTCIfNotClosed {
            issueStatsRequest(callback, request)
        } ?: false
        if (!issued) {
            callback.onStatsDelivered(RTCStatsReport(0, emptyMap()))
        }
    }

    /**
     * On the RTC thread: counts the request in [statsGate] and issues it.
     *
     * @return false when the request was not issued; it is then not counted either, so no drain
     * waits for it.
     */
    private fun issueStatsRequest(
        callback: RTCStatsCollectorCallback,
        request: PeerConnection.(RTCStatsCollectorCallback) -> Unit,
    ): Boolean {
        if (!statsGate.tryAcquire()) {
            return false
        }
        val settled = AtomicBoolean(false)
        fun settle() {
            if (settled.compareAndSet(false, true)) {
                statsGate.release()
            }
        }
        val tracked = RTCStatsCollectorCallback { report ->
            // Before the app's callback, so slow app code cannot hold up a teardown.
            settle()
            callback.onStatsDelivered(report)
        }
        // Not a suspending call: a CancellationException out of it would be no caller's cancellation.
        var requested = false
        try {
            peerConnection.request(tracked)
            requested = true
        } catch (e: IllegalStateException) {
            // The sender or receiver the stats were asked for is already gone.
            LKLog.d(e) { "Stats request could not be issued." }
        } catch (e: Exception) {
            LKLog.w(e) { "Stats request could not be issued." }
        } finally {
            // Whatever stopped the request, a drain must not wait for it.
            if (!requested) {
                settle()
            }
        }
        return requested
    }

    /**
     * Refuses further stats requests and waits (bounded) for the ones in flight to deliver.
     * Must run before [close]: a native stats request completing against a disposed peer
     * connection crashes on libwebrtc's network thread. This covers the app's own polling as
     * well, which nothing else in the SDK can see or stop.
     *
     * A request is either counted before this refuses new ones, and waited for, or refused: the
     * check and the count are one atomic step, see [StatsRequestGate].
     */
    suspend fun drainStats(timeout: Duration) {
        statsGate.close()
        try {
            withDeadline(timeout) {
                statsGate.awaitIdle()
            }
        } catch (e: TimeoutException) {
            LKLog.w(e) { "Timed out waiting for in-flight stats requests before teardown." }
        }
    }

    fun updateRTCConfig(config: RTCConfiguration) {
        executeRTCIfNotClosed {
            peerConnection.setConfiguration(config)
        }
    }

    fun registerTrackBitrateInfo(cid: String, trackBitrateInfo: TrackBitrateInfo) {
        trackBitrates[TrackBitrateInfoKey.Cid(cid)] = trackBitrateInfo
    }

    fun registerTrackBitrateInfo(transceiver: RtpTransceiver, trackBitrateInfo: TrackBitrateInfo) {
        trackBitrates[TrackBitrateInfoKey.Transceiver(transceiver)] = trackBitrateInfo
    }

    /**
     * Records when the connection attempt that created this transport began, as
     * [android.os.SystemClock.elapsedRealtime] milliseconds. A video offer created before the
     * setup completes uses the time elapsed since then as the setup time.
     */
    fun setConnectStartedAt(elapsedRealtimeMs: Long) {
        connectStartedAtMs = elapsedRealtimeMs
    }

    /**
     * Records how long this peer connection took to set up. Called once, after the initial
     * connect succeeds; resumes and ICE restarts keep the estimator and never call this.
     */
    fun setConnectionSetupTime(setupTime: Duration) {
        connectionSetupTime = setupTime
    }

    /**
     * The setup time the start bitrate hint is derived from: the completed setup time once the
     * primary transport has connected, or, for a video offer created before then (an app that
     * publishes as soon as the join completes), the time the connection has been setting up so
     * far. That is a lower bound on the eventual setup time, so it can only err toward the
     * 1 Mbps ceiling.
     */
    private fun connectionSetupTimeForOffer(): Duration? {
        return connectionSetupTime
            ?: connectStartedAtMs?.let { startedAtMs -> (SystemClock.elapsedRealtime() - startedAtMs).milliseconds }
    }

    suspend fun isConnected(): Boolean {
        return launchRTCIfNotClosed {
            peerConnection.isConnected()
        } ?: false
    }

    suspend fun iceConnectionState(): PeerConnection.IceConnectionState {
        return launchRTCIfNotClosed {
            peerConnection.iceConnectionState()
        } ?: PeerConnection.IceConnectionState.CLOSED
    }

    suspend fun connectionState(): PeerConnection.PeerConnectionState {
        return launchRTCIfNotClosed {
            peerConnection.connectionState()
        } ?: PeerConnection.PeerConnectionState.CLOSED
    }

    suspend fun signalingState(): SignalingState {
        return launchRTCIfNotClosed {
            peerConnection.signalingState()
        } ?: SignalingState.CLOSED
    }

    @OptIn(ExperimentalContracts::class)
    private suspend inline fun <T> launchRTCIfNotClosed(noinline action: suspend CoroutineScope.() -> T): T? {
        contract { callsInPlace(action, InvocationKind.AT_MOST_ONCE) }
        if (isClosed()) {
            return null
        }
        return launchBlockingOnRTCThread(rtcThreadToken) {
            return@launchBlockingOnRTCThread if (isClosed()) {
                null
            } else {
                action()
            }
        }
    }

    @OptIn(ExperimentalContracts::class)
    private fun <T> executeRTCIfNotClosed(action: () -> T): T? {
        contract { callsInPlace(action, InvocationKind.AT_MOST_ONCE) }
        if (isClosed()) {
            return null
        }
        return executeBlockingOnRTCThread(rtcThreadToken) {
            return@executeBlockingOnRTCThread if (isClosed()) {
                null
            } else {
                action()
            }
        }
    }

    @AssistedFactory
    interface Factory {
        fun create(
            config: RTCConfiguration,
            pcObserver: PeerConnection.Observer,
            listener: Listener?,
        ): PeerConnectionTransport
    }
}

private const val DD_EXTENSION_URI = "https://aomediacodec.github.io/av1-rtp-spec/#dependency-descriptor-rtp-header-extension"

/**
 * @suppress
 */
@VisibleForTesting
fun ensureVideoDDExtensionForSVC(mediaDesc: MediaDescription) {
    val codec = mediaDesc.getRtps()
        .firstOrNull()
        ?.second
        ?.codec ?: return
    if (!isSVCCodec(codec)) {
        return
    }

    var maxId = 0L

    val ddFound = mediaDesc.getExts().any { (_, ext) ->
        if (ext.uri == DD_EXTENSION_URI) {
            return@any true
        }
        if (ext.value > maxId) {
            maxId = ext.value
        }
        false
    }

    // Not found, add manually
    if (!ddFound) {
        mediaDesc.addAttribute(
            SdpExt(
                value = maxId + 1,
                uri = DD_EXTENSION_URI,
                config = null,
                direction = null,
                encryptUri = null,
            ).toAttributeField(),
        )
    }
}

/*
 * Video codecs use a very low bitrate at the beginning and increase slowly by
 * the bandwidth estimator until they reach the target bitrate. The process commonly
 * costs more than 10 seconds causing subscribers to get blurry video at the first
 * few seconds. We use x-google-start-bitrate to hint the BWE to start higher.
 *
 * Why 90%: Gives ~10% headroom for bandwidth estimation while starting close to target.
 * Why same for all codecs: Target bitrate already accounts for codec efficiency
 * (e.g., users set lower targets for VP9/AV1 knowing they're more efficient).
 * Why cap camera at 1 Mbps: Prevents BWE from starting too aggressively on high bitrate tracks.
 */
private const val startBitrateMultiplier = 0.9

/** Maximum x-google-start-bitrate in kbps. 1 Mbps prevents BWE from starting too aggressively. */
private const val maxStartBitrateKbps = 1000L

/**
 * Minimum x-google-start-bitrate in kbps: libwebrtc's own default starting estimate. A target
 * below this gets no hint, since seeding above the real capacity costs more than the ramp it
 * saves, and a slow connection is seeded no higher than this.
 */
private const val minTargetBitrateKbps = 300L

/**
 * Connection setup times bounding the ramp in [computeTrackStartBitrate]: at or below the first
 * the hint is capped at [maxStartBitrateKbps], at or above the second at [minTargetBitrateKbps].
 * Measured on shaped links (CLT-3380): healthy links set up in under 860 ms, a 1 Mbps link with
 * 150 ms RTT took 1.1–1.7 s, a 500 kbps link ~2.3 s at the median, and a 300 kbps link never
 * under 3 s. The first sits above the 1 Mbps link, which a lower seed only slows down, and the
 * second above the 500 kbps link's median, so only links that cannot carry more land at the floor.
 */
private val setupTimeForMaxBitrate = 1500.milliseconds
private val setupTimeForMinBitrate = 3500.milliseconds

@VisibleForTesting
internal fun ensureCodecBitrates(
    media: MediaDescription,
    trackBitrates: Map<TrackBitrateInfoKey, TrackBitrateInfo>,
) {
    ensureCodecBitrates(
        media = media,
        trackBitrates = trackBitrates,
        connectionStartBitrate = computeConnectionStartBitrate(trackBitrates.values),
    )
}

/*
 * These codec fmtp params are connection-scoped, not m-section-scoped. libwebrtc reads them per
 * m-section (WebRtcVideoSendChannel::ApplyChangedParams -> GetBitrateConfigForCodec) but pushes the
 * result into the shared Call via SetSdpBitrateParameters, where RtpBitrateConfigurator stores one
 * config for the whole peer connection. Two m-sections carrying different values is last-writer-wins.
 *
 * Hence: one value, written to every video m-section, once.
 *
 * Write it once because the value persists. RtpBitrateConfigurator keeps start_bitrate_bps in its
 * stored config and re-applies it on every network route change (RtpTransportControllerSend::
 * OnNetworkRouteChanged reads GetConfig()), so a WiFi-to-cellular handover re-seeds the estimator
 * from this hint with no renegotiation. Rewriting it later is at best a no-op (libwebrtc ignores an
 * unchanged value, and only re-reads it when the send codec changes) and at worst restarts a
 * converged bandwidth estimator, so a full reconnect -- a new peer connection, a new estimator -- is
 * the only thing that should seed it again.
 *
 * Never write x-google-max-bitrate. The same Call-level promotion turns a per-track cap into a
 * ceiling on total send bandwidth, so a 2.3 Mbps camera would starve a concurrent 3 Mbps screen
 * share. libwebrtc carries a TODO conceding this is wrong ("codec max bitrate should probably not
 * affect global call max bitrate"). Per-track and per-layer caps belong in
 * RtpParameters.Encoding.maxBitrateBps, which is genuinely scoped per encoding. client-sdk-js and
 * the Rust SDK never write it either.
 */
@VisibleForTesting
internal fun ensureCodecBitrates(
    media: MediaDescription,
    trackBitrates: Map<TrackBitrateInfoKey, TrackBitrateInfo>,
    connectionStartBitrate: Long?,
) {
    val startBitrate = connectionStartBitrate ?: return
    val (_, codecPayload) = findTrackCodecBitrateInfo(media, trackBitrates) ?: return

    val fmtps = media.getFmtps()
    var fmtpFound = false
    for ((attribute, fmtp) in fmtps) {
        if (fmtp.payload == codecPayload) {
            fmtpFound = true
            if (fmtp.config.contains("x-google-start-bitrate")) {
                return
            }
            attribute.value = "${fmtp.payload} ${fmtp.config};x-google-start-bitrate=$startBitrate"
            break
        }
    }

    if (!fmtpFound) {
        media.addAttribute(
            SdpFmtp(
                payload = codecPayload,
                config = "x-google-start-bitrate=$startBitrate",
            ).toAttributeField(),
        )
    }
}

private fun computeConnectionStartBitrate(
    mediaDescriptions: Collection<MediaDescription>,
    trackBitrates: Map<TrackBitrateInfoKey, TrackBitrateInfo>,
    connectionSetupTime: Duration?,
): Long? {
    // Use only video m-sections in the current SDP. trackBitrates can contain
    // stale entries after unpublish, and those must not affect the connection hint.
    return mediaDescriptions
        .asSequence()
        .filter { media -> media.media.mediaType == "video" }
        .mapNotNull { media -> findTrackCodecBitrateInfo(media, trackBitrates)?.trackBitrateInfo }
        .mapNotNull { trackBitrateInfo -> computeTrackStartBitrate(trackBitrateInfo, connectionSetupTime) }
        .maxOrNull()
}

/**
 * @suppress
 */
@VisibleForTesting
internal fun computeConnectionStartBitrate(
    trackBitrates: Collection<TrackBitrateInfo>,
    connectionSetupTime: Duration? = null,
): Long? {
    return trackBitrates
        .mapNotNull { trackBitrateInfo -> computeTrackStartBitrate(trackBitrateInfo, connectionSetupTime) }
        .maxOrNull()
}

private data class TrackCodecBitrateInfo(
    val trackBitrateInfo: TrackBitrateInfo,
    val codecPayload: Long,
)

private fun findTrackCodecBitrateInfo(
    media: MediaDescription,
    trackBitrates: Map<TrackBitrateInfoKey, TrackBitrateInfo>,
): TrackCodecBitrateInfo? {
    val msid = media.getMsid()?.value ?: return null
    for ((key, trackBitrateInfo) in trackBitrates) {
        if (key !is TrackBitrateInfoKey.Cid) {
            continue
        }
        if (!msid.contains(key.value)) {
            continue
        }
        val (_, rtp) = media.getRtps()
            .firstOrNull { (_, rtp) -> rtp.codec.equals(trackBitrateInfo.codec, ignoreCase = true) }
            ?: continue
        return TrackCodecBitrateInfo(
            trackBitrateInfo = trackBitrateInfo,
            codecPayload = rtp.payload,
        )
    }
    return null
}

private fun computeTrackStartBitrate(trackBr: TrackBitrateInfo, connectionSetupTime: Duration?): Long? {
    if (trackBr.targetBitrateKbps < minTargetBitrateKbps) {
        return null
    }

    // Connection setup time (signaling join plus ICE/DTLS) is the only network signal there is
    // before the first video offer, since libwebrtc cannot probe the path until a video sender
    // exists. It grows with round-trip time and loss, which also mark the links where a 1 Mbps
    // seed overshoots, so the cap ramps linearly from maxStartBitrateKbps at
    // setupTimeForMaxBitrate down to minTargetBitrateKbps at setupTimeForMinBitrate. Without a
    // setup time (an offer before the connect completed) the cap stays at the 1 Mbps ceiling.
    val capKbps = connectionSetupTime?.let { setupTime ->
        val fast = setupTimeForMaxBitrate.inWholeMilliseconds.toDouble()
        val slow = setupTimeForMinBitrate.inWholeMilliseconds.toDouble()
        val ramp = ((setupTime.inWholeMilliseconds - fast) / (slow - fast)).coerceIn(0.0, 1.0)
        (maxStartBitrateKbps - ramp * (maxStartBitrateKbps - minTargetBitrateKbps)).roundToLong()
    } ?: maxStartBitrateKbps

    val calculatedStartBitrate = (trackBr.targetBitrateKbps * startBitrateMultiplier).roundToLong()
    // Screen share is exempt from the 1 Mbps ceiling, but once the cap is below it, a connection
    // that slow cannot carry an uncapped screen-share seed either.
    return if (trackBr.isScreenShare && capKbps >= maxStartBitrateKbps) {
        calculatedStartBitrate
    } else {
        minOf(calculatedStartBitrate, capKbps)
    }
}

internal fun isSVCCodec(codec: String?): Boolean {
    return codec != null &&
        ("av1".equals(codec, ignoreCase = true) ||
            "vp9".equals(codec, ignoreCase = true))
}

/**
 * The bitrate a local video track was published at, used to derive the connection-level
 * `x-google-start-bitrate` hint in [ensureCodecBitrates].
 *
 * Carries no max bitrate: per-track and per-layer caps belong in
 * [livekit.org.webrtc.RtpParameters.Encoding.maxBitrateBps], not in SDP.
 *
 * @param codec The codec the track is published with, matched against the m-section's rtpmap.
 * @param targetBitrateKbps The track's target bitrate in **kbps** (not bps). For SVC this is the
 *   single encoding's bitrate; for simulcast it is the sum across layers, since the bandwidth
 *   estimator has to carry all of them.
 * @param isScreenShare Whether the track is a screen share. Screen shares are exempt from the
 *   [maxStartBitrateKbps] cap: they are typically published at high bitrates for text legibility,
 *   and unlike camera content a conservative start is more costly than a brief overshoot.
 */
internal data class TrackBitrateInfo(
    val codec: String,
    val targetBitrateKbps: Long,
    val isScreenShare: Boolean = false,
)

/**
 * Identifies the local track a [TrackBitrateInfo] belongs to.
 */
internal sealed class TrackBitrateInfoKey {
    data class Cid(val value: String) : TrackBitrateInfoKey()
    data class Transceiver(val value: RtpTransceiver) : TrackBitrateInfoKey()
}
