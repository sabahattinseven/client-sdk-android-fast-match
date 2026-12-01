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

import dagger.assisted.Assisted
import dagger.assisted.AssistedFactory
import dagger.assisted.AssistedInject
import io.livekit.android.coroutines.closeableSdkCoroutineScope
import io.livekit.android.dagger.InjectionNames
import io.livekit.android.events.ParticipantEvent
import io.livekit.android.events.RoomEvent
import io.livekit.android.room.SignalClient
import io.livekit.android.room.track.RemoteAudioTrack
import io.livekit.android.room.track.RemoteTrackPublication
import io.livekit.android.room.track.RemoteVideoTrack
import io.livekit.android.room.track.Track
import io.livekit.android.room.track.TrackException
import io.livekit.android.util.LKLog
import io.livekit.android.webrtc.RTCStatsGetter
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import livekit.LivekitModels
import livekit.LivekitRtc
import livekit.org.webrtc.MediaStreamTrack
import livekit.org.webrtc.RtpReceiver
import javax.inject.Named

/**
 * A representation of a remote participant.
 */
class RemoteParticipant(
    sid: Sid,
    identity: Identity? = null,
    internal val signalClient: SignalClient,
    private val ioDispatcher: CoroutineDispatcher,
    defaultDispatcher: CoroutineDispatcher,
    private val audioTrackFactory: RemoteAudioTrack.Factory,
    private val videoTrackFactory: RemoteVideoTrack.Factory,
) : Participant(sid, identity, defaultDispatcher) {
    /**
     * Note: This constructor does not update all info due to event listener race conditions.
     *
     * Callers are responsible for calling through to [updateFromInfo] once ready.
     *
     * @suppress
     */
    @AssistedInject
    constructor(
        @Assisted info: LivekitModels.ParticipantInfo,
        signalClient: SignalClient,
        @Named(InjectionNames.DISPATCHER_IO)
        ioDispatcher: CoroutineDispatcher,
        @Named(InjectionNames.DISPATCHER_DEFAULT)
        defaultDispatcher: CoroutineDispatcher,
        audioTrackFactory: RemoteAudioTrack.Factory,
        videoTrackFactory: RemoteVideoTrack.Factory,
    ) : this(
        Sid(info.sid),
        Identity(info.identity),
        signalClient,
        ioDispatcher,
        defaultDispatcher,
        audioTrackFactory,
        videoTrackFactory,
    ) {
        super.updateFromInfo(info)
    }

    @AssistedFactory
    interface Factory {
        fun create(
            info: LivekitModels.ParticipantInfo,
        ): RemoteParticipant
    }

    /**
     * The [io.livekit.android.room.Room.sessionId] of the session this participant belongs to.
     * Events about this participant and its tracks carry it as [RoomEvent.sessionId].
     */
    @Volatile
    var sessionId: Long = 0L
        internal set

    /** Media retries and permission events; closed once the participant has left the room. */
    private val coroutineScope = closeableSdkCoroutineScope("RemoteParticipant", defaultDispatcher)

    @Volatile
    private var removedFromRoom = false

    /**
     * The room's collector of this participant's events, cancelled by the room once the participant
     * has left.
     */
    @Volatile
    internal var roomEventsJob: Job? = null

    /**
     * Ends the work this participant does for the room once it has left: pending media retries, and
     * the events they and permission updates would post. The room calls it before unpublishing the
     * participant's tracks, so that a pending retry cannot attach one afterwards.
     */
    internal fun onRemovedFromRoom() {
        removedFromRoom = true
        coroutineScope.close()
    }

    /**
     * Get a track publication with the corresponding sid.
     */
    fun getTrackPublication(sid: String): RemoteTrackPublication? = trackPublications[sid] as? RemoteTrackPublication

    /**
     * @suppress
     */
    override fun updateFromInfo(info: LivekitModels.ParticipantInfo) {
        super.updateFromInfo(info)

        val validTrackPublication = mutableMapOf<String, RemoteTrackPublication>()
        val newTrackPublications = mutableMapOf<String, RemoteTrackPublication>()

        for (trackInfo in info.tracksList) {
            val trackSid = trackInfo.sid
            var publication = getTrackPublication(trackSid)

            if (publication == null) {
                publication = RemoteTrackPublication(
                    trackInfo,
                    participant = this,
                    ioDispatcher = ioDispatcher,
                    autoSubscribe = signalClient.lastOptions?.autoSubscribe ?: true
                )

                newTrackPublications[trackSid] = publication
                addTrackPublication(publication)
            } else {
                publication.updateFromInfo(trackInfo)
            }

            validTrackPublication[trackSid] = publication
        }

        for (publication in newTrackPublications.values) {
            internalListener?.onTrackPublished(publication, this)
            eventBus.postEvent(ParticipantEvent.TrackPublished(this, publication), scope)
        }

        val invalidKeys = trackPublications.keys - validTrackPublication.keys
        for (invalidKey in invalidKeys) {
            val publication = trackPublications[invalidKey] ?: continue
            unpublishTrack(publication.sid, true)
        }
    }

    /**
     * @suppress
     */
    @Suppress("LongParameterList")
    fun addSubscribedMediaTrack(
        mediaTrack: MediaStreamTrack,
        sid: String,
        statsGetter: RTCStatsGetter,
        receiver: RtpReceiver,
        autoManageVideo: Boolean = false,
        triesLeft: Int = MEDIA_TRACK_MAX_RETRIES,
    ) {
        if (removedFromRoom) {
            return
        }
        val publication = getTrackPublication(sid)

        // We may receive subscribed tracks before publications come in. Retry until then.
        if (publication == null) {
            if (triesLeft == 0) {
                val message = "Could not find published track with sid: $sid"
                val exception = TrackException.InvalidTrackStateException(message)
                LKLog.e { "remote participant ${this.sid} --- $message" }

                reportSubscriptionFailure(sid, exception)
            } else {
                coroutineScope.launch {
                    // Progressive backoff: media commonly beats the publication
                    // metadata right after a fast (re)join, so short first
                    // retries keep time-to-first-frame low.
                    val attempt = MEDIA_TRACK_MAX_RETRIES - triesLeft
                    delay(MEDIA_TRACK_RETRY_DELAYS_MS.getOrElse(attempt) { MEDIA_TRACK_MAX_RETRY_DELAY_MS })
                    // Disposed means the subscriber connection that delivered it has closed. A plain
                    // field read with no native call: off the RTC thread only a hint, enough to skip.
                    if (mediaTrack.isDisposed) {
                        LKLog.d { "remote participant ${this@RemoteParticipant.sid} --- dropping track $sid, its connection closed" }
                        return@launch
                    }
                    addSubscribedMediaTrack(mediaTrack, sid, statsGetter, receiver = receiver, autoManageVideo, triesLeft - 1)
                }
            }
            return
        }

        if (publication.track?.rtcTrack === mediaTrack) {
            return
        }

        // The wrapper class tells the kind (libwebrtc creates an AudioTrack or a VideoTrack for each
        // remote track), so no native call is needed here, which may run off the RTC thread.
        val track: Track = when (mediaTrack) {
            is livekit.org.webrtc.AudioTrack -> audioTrackFactory.create(rtcTrack = mediaTrack, name = "", receiver = receiver)
            is livekit.org.webrtc.VideoTrack -> videoTrackFactory.create(
                rtcTrack = mediaTrack,
                name = "",
                autoManageVideo = autoManageVideo,
                receiver = receiver,
            )

            else -> {
                val exception = TrackException.InvalidTrackTypeException("invalid track type: ${mediaTrack.javaClass.name}")
                LKLog.e { "remote participant ${this.sid} --- ${exception.message}" }
                reportSubscriptionFailure(sid, exception)
                return
            }
        }

        track.statsGetter = statsGetter

        publication.track = track
        publication.subscriptionAllowed = true
        track.name = publication.name
        track.sid = publication.sid

        addTrackPublication(publication)
        track.start()

        // TODO: how does mediatrack send ended event?

        internalListener?.onTrackSubscribed(track, publication, this)
        eventBus.postEvent(ParticipantEvent.TrackSubscribed(this, track, publication), scope)
    }

    private fun reportSubscriptionFailure(trackSid: String, exception: TrackException) {
        internalListener?.onTrackSubscriptionFailed(trackSid, exception, this)
        eventBus.postEvent(ParticipantEvent.TrackSubscriptionFailed(this, trackSid, exception), scope)
    }

    fun unpublishTrack(trackSid: String, sendUnpublish: Boolean = false) {
        val publication = trackPublications[trackSid] as? RemoteTrackPublication ?: return
        updateTrackPublications { remove(trackSid) }

        val track = publication.track
        if (track != null) {
            @Suppress("SwallowedException")
            try {
                track.stop()
            } catch (e: Exception) {
                // track may already be disposed, ignore.
            }
            internalListener?.onTrackUnsubscribed(track, publication, this)
            eventBus.postEvent(ParticipantEvent.TrackUnsubscribed(this, track, publication), scope)
        }
        if (sendUnpublish) {
            internalListener?.onTrackUnpublished(publication, this)
            eventBus.postEvent(ParticipantEvent.TrackUnpublished(this, publication), scope)
        }
        publication.track = null
    }

    internal fun onSubscriptionPermissionUpdate(subscriptionPermissionUpdate: LivekitRtc.SubscriptionPermissionUpdate) {
        val pub = trackPublications[subscriptionPermissionUpdate.trackSid] as? RemoteTrackPublication ?: return

        if (pub.subscriptionAllowed != subscriptionPermissionUpdate.allowed) {
            pub.subscriptionAllowed = subscriptionPermissionUpdate.allowed

            eventBus.postEvent(
                ParticipantEvent.TrackSubscriptionPermissionChanged(this, pub, pub.subscriptionAllowed),
                coroutineScope,
            )
        }
    }

    internal fun onSubscriptionError(subscriptionResponse: LivekitRtc.SubscriptionResponse) {
        val trackSid = subscriptionResponse.trackSid
        if (trackPublications[trackSid] !is RemoteTrackPublication) {
            return
        }

        val exception = subscriptionErrorException(subscriptionResponse.err)
        internalListener?.onTrackSubscriptionFailed(trackSid, exception, this)
        eventBus.postEvent(ParticipantEvent.TrackSubscriptionFailed(this, trackSid, exception), scope)
    }

    private fun subscriptionErrorException(error: LivekitModels.SubscriptionError): TrackException {
        return when (error) {
            LivekitModels.SubscriptionError.SE_CODEC_UNSUPPORTED -> TrackException.MediaException("Codec not supported")
            LivekitModels.SubscriptionError.SE_TRACK_NOTFOUND -> TrackException.InvalidTrackStateException("Track not found")
            LivekitModels.SubscriptionError.SE_UNKNOWN,
            LivekitModels.SubscriptionError.UNRECOGNIZED,
            -> TrackException.InvalidTrackStateException("Subscription failed")
        }
    }

    // Internal methods just for posting events.
    internal fun onDataReceived(event: RoomEvent.DataReceived) {
        eventBus.postEvent(ParticipantEvent.DataReceived(this, event.data, event.topic, event.encryptionType), scope)
    }
}

private const val MEDIA_TRACK_MAX_RETRIES = 20
private val MEDIA_TRACK_RETRY_DELAYS_MS = listOf(10L, 20L, 40L, 80L)
private const val MEDIA_TRACK_MAX_RETRY_DELAY_MS = 150L
