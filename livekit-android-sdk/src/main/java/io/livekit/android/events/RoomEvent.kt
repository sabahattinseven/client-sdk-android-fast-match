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

package io.livekit.android.events

import io.livekit.android.annotations.Beta
import io.livekit.android.e2ee.E2EEState
import io.livekit.android.room.Room
import io.livekit.android.room.participant.ConnectionQuality
import io.livekit.android.room.participant.LocalParticipant
import io.livekit.android.room.participant.Participant
import io.livekit.android.room.participant.ParticipantPermission
import io.livekit.android.room.participant.RemoteParticipant
import io.livekit.android.room.track.LocalTrackPublication
import io.livekit.android.room.track.RemoteTrackPublication
import io.livekit.android.room.track.Track
import io.livekit.android.room.track.TrackException
import io.livekit.android.room.track.TrackPublication
import io.livekit.android.room.types.TranscriptionSegment
import livekit.LivekitModels

sealed class RoomEvent(val room: Room) : Event() {

    private val createdInSession: Long = room.sessionId

    /**
     * The [Room.sessionId] of the session this event belongs to.
     *
     * Events are delivered asynchronously, so an event of a session that has already ended can
     * arrive after the next [Room.connect] or [Room.switchRoom] has started; compare this with
     * [Room.sessionId] to tell. Events about a remote participant and its tracks belong to that
     * participant's session ([RemoteParticipant.sessionId]), the others to the session current when
     * they happened. [RoomSwitching] belongs to the session being switched to.
     */
    val sessionId: Long
        get() = (sessionParticipant as? RemoteParticipant)?.sessionId ?: createdInSession

    /** The participant whose session this event belongs to, when it is about one. */
    internal open val sessionParticipant: Participant?
        get() = null

    /**
     * Connected to Room
     */
    class Connected(room: Room) : RoomEvent(room)

    /**
     * A network change has been detected and LiveKit attempts to reconnect to the room
     * When reconnect attempts succeed, the room state will be kept, including tracks that are subscribed/published
     */
    class Reconnecting(room: Room) : RoomEvent(room)

    /**
     * The reconnect attempt had been successful
     */
    class Reconnected(room: Room) : RoomEvent(room)

    /**
     * A switch to a different room has started via [Room.switchRoom].
     *
     * The room's remote participants are removed ([ParticipantDisconnected] is
     * emitted for each), while locally published tracks and their capture
     * pipelines are kept alive for the new room. The room never enters
     * [Room.State.DISCONNECTED] and no [Disconnected] event is emitted.
     */
    class RoomSwitching(room: Room) : RoomEvent(room)

    /**
     * A switch started via [Room.switchRoom] has completed and the room is
     * connected to the new room. Local tracks are republished automatically;
     * the new room's participants arrive via [ParticipantConnected] and
     * [TrackSubscribed] events.
     */
    class RoomSwitched(room: Room) : RoomEvent(room)

    /**
     * Disconnected from room
     *
     * Posted once the session's connection, remote participants and local publications have been
     * released. Delivered asynchronously like every event, so it can arrive after a new
     * [Room.connect] has started; [sessionId] tells which session ended. [Room.connect] lists the
     * [reason] of a connection attempt that did not complete.
     *
     * When the session's peer connections could not be released, it is posted all the same, once the
     * rest is released: the session has ended. An ERROR is logged then. The room keeps its shared
     * resources and the microphone recorder, which those connections may still use, until a later
     * [Room.connect] drops the connections; once [Room.release] has run, it keeps them for good.
     */
    class Disconnected(room: Room, val error: Exception?, val reason: DisconnectReason) : RoomEvent(room)

    /**
     * When a [RemoteParticipant] joins after the local participant. It will not emit events
     * for participants that are already in the room
     */
    class ParticipantConnected(room: Room, val participant: RemoteParticipant) : RoomEvent(room) {
        override val sessionParticipant: Participant?
            get() = participant
    }

    /**
     * When a [RemoteParticipant] leaves after the local participant has joined.
     */
    class ParticipantDisconnected(room: Room, val participant: RemoteParticipant) : RoomEvent(room) {
        override val sessionParticipant: Participant?
            get() = participant
    }

    /**
     * Active speakers changed. List of speakers are ordered by their audio level. loudest
     * speakers first. This will include the [LocalParticipant] too.
     */
    class ActiveSpeakersChanged(room: Room, val speakers: List<Participant>) : RoomEvent(room)

    class RoomMetadataChanged(
        room: Room,
        val newMetadata: String?,
        val prevMetadata: String?,
    ) : RoomEvent(room)

    // Participant callbacks
    /**
     * Participant metadata is a simple way for app-specific state to be pushed to all users.
     * When RoomService.UpdateParticipantMetadata is called to change a participant's state,
     * this event will be fired for all clients in the room.
     */
    class ParticipantMetadataChanged(
        room: Room,
        val participant: Participant,
        val prevMetadata: String?,
    ) : RoomEvent(room) {
        override val sessionParticipant: Participant?
            get() = participant
    }

    /**
     * When a participant's attributes are changed, fired for all participants
     */
    class ParticipantAttributesChanged(
        room: Room,
        val participant: Participant,
        /**
         * The attributes that have changed and their new associated values.
         */
        val changedAttributes: Map<String, String>,
        /**
         * The old attributes prior to change.
         */
        val oldAttributes: Map<String, String>,
    ) : RoomEvent(room) {
        override val sessionParticipant: Participant?
            get() = participant
    }

    class ParticipantNameChanged(
        room: Room,
        val participant: Participant,
        val name: String?,
    ) : RoomEvent(room) {
        override val sessionParticipant: Participant?
            get() = participant
    }

    /**
     * The participant was muted.
     *
     * For the local participant, the callback will be called if setMute was called on the
     * [LocalTrackPublication], or if the server has requested the participant to be muted
     */
    class TrackMuted(room: Room, val publication: TrackPublication, val participant: Participant) : RoomEvent(room) {
        override val sessionParticipant: Participant?
            get() = participant
    }

    /**
     * The participant was unmuted.
     *
     * For the local participant, the callback will be called if setMute was called on the
     * [LocalTrackPublication], or if the server has requested the participant to be muted
     */
    class TrackUnmuted(room: Room, val publication: TrackPublication, val participant: Participant) : RoomEvent(room) {
        override val sessionParticipant: Participant?
            get() = participant
    }

    /**
     * Fired when the first remote participant has subscribed to the localParticipant's track
     */
    class LocalTrackSubscribed(room: Room, val publication: LocalTrackPublication, val participant: LocalParticipant) : RoomEvent(room)

    /**
     * When a new track is published to room after the local participant has joined. It will
     * not fire for tracks that are already published
     */
    class TrackPublished(room: Room, val publication: TrackPublication, val participant: Participant) : RoomEvent(room) {
        override val sessionParticipant: Participant?
            get() = participant
    }

    /**
     * Error had occurred while publishing a track, for LocalParticipant only
     * not fire for tracks that are already published
     */
    class TrackPublicationFailed(
        room: Room,
        val track: Track,
        val participant: LocalParticipant,
        /**
         * Why publishing failed. A [TrackException.MicrophoneUnavailableException] means the
         * microphone could not be opened.
         */
        val e: TrackException.PublishException,
    ) : RoomEvent(room)

    /**
     * A [Participant] has unpublished a track
     */
    class TrackUnpublished(room: Room, val publication: TrackPublication, val participant: Participant) :
        RoomEvent(room) {
        override val sessionParticipant: Participant?
            get() = participant
    }

    /**
     * The [LocalParticipant] has subscribed to a new track. This event will always fire as
     * long as new tracks are ready for use.
     */
    class TrackSubscribed(
        room: Room,
        val track: Track,
        val publication: TrackPublication,
        val participant: RemoteParticipant,
    ) : RoomEvent(room) {
        override val sessionParticipant: Participant?
            get() = participant
    }

    /**
     * Could not subscribe to a track
     */
    class TrackSubscriptionFailed(
        room: Room,
        val sid: String,
        val exception: Exception,
        val participant: RemoteParticipant,
    ) : RoomEvent(room) {
        override val sessionParticipant: Participant?
            get() = participant
    }

    /**
     * A subscribed track is no longer available. Clients should listen to this event and ensure
     * the track removes all renderers
     */
    class TrackUnsubscribed(
        room: Room,
        val track: Track,
        val publications: TrackPublication,
        val participant: RemoteParticipant,
    ) : RoomEvent(room) {
        override val sessionParticipant: Participant?
            get() = participant
    }

    /**
     * A track's stream state has changed.
     */
    class TrackStreamStateChanged(
        room: Room,
        val trackPublication: TrackPublication,
        val streamState: Track.StreamState,
    ) : RoomEvent(room)

    /**
     * A remote track's subscription permissions have changed.
     */
    class TrackSubscriptionPermissionChanged(
        room: Room,
        val participant: RemoteParticipant,
        val trackPublication: RemoteTrackPublication,
        val subscriptionAllowed: Boolean,
    ) : RoomEvent(room) {
        override val sessionParticipant: Participant?
            get() = participant
    }

    /**
     * Received data published by another participant
     *
     * @param data the published data
     * @param participant the participant if available
     */
    class DataReceived(
        room: Room,
        val data: ByteArray,
        val participant: RemoteParticipant?,
        val topic: String?,
        val encryptionType: LivekitModels.Encryption.Type,
    ) :
        RoomEvent(room) {
        override val sessionParticipant: Participant?
            get() = participant
    }

    /**
     * The connection quality for a participant has changed.
     *
     * @param participant Either a remote participant or [Room.localParticipant]
     * @param quality the new connection quality
     */
    class ConnectionQualityChanged(room: Room, val participant: Participant, val quality: ConnectionQuality) :
        RoomEvent(room) {
        override val sessionParticipant: Participant?
            get() = participant
    }

    class FailedToConnect(room: Room, val error: Throwable) : RoomEvent(room)

    /**
     * A participant's permissions have changed.
     *
     * Currently only fires for the local participant.
     */
    class ParticipantPermissionsChanged(
        room: Room,
        val participant: Participant,
        val newPermissions: ParticipantPermission?,
        val oldPermissions: ParticipantPermission?,
    ) : RoomEvent(room) {
        override val sessionParticipant: Participant?
            get() = participant
    }

    /**
     * The recording of a room has started/stopped.
     */
    class RecordingStatusChanged(room: Room, isRecording: Boolean) : RoomEvent(room)

    /**
     * The E2EE state of a track has changed.
     */
    class TrackE2EEStateEvent(
        room: Room,
        val track: Track,
        val publication: TrackPublication,
        val participant: Participant,
        var state: E2EEState,
    ) : RoomEvent(room) {
        override val sessionParticipant: Participant?
            get() = participant
    }

    @Beta
    class TranscriptionReceived(
        room: Room,
        /**
         * The transcription segments.
         */
        val transcriptionSegments: List<TranscriptionSegment>,
        /**
         * The applicable participant these transcriptions apply to.
         */
        val participant: Participant?,
        /**
         * The applicable track publication these transcriptions apply to.
         */
        val publication: TrackPublication?,
    ) : RoomEvent(room) {
        override val sessionParticipant: Participant?
            get() = participant
    }

    /**
     * The state for a participant has changed.
     */
    class ParticipantStateChanged(
        room: Room,
        val participant: Participant,
        val newState: Participant.State,
        val oldState: Participant.State,
    ) : RoomEvent(room) {
        override val sessionParticipant: Participant?
            get() = participant
    }
}

enum class DisconnectReason {
    UNKNOWN_REASON,
    CLIENT_INITIATED,
    DUPLICATE_IDENTITY,
    SERVER_SHUTDOWN,
    PARTICIPANT_REMOVED,
    ROOM_DELETED,
    STATE_MISMATCH,
    JOIN_FAILURE,
    MIGRATION,
    SIGNAL_CLOSE,
    ROOM_CLOSED,
    USER_UNAVAILABLE,
    USER_REJECTED,
    SIP_TRUNK_FAILURE,
    CONNECTION_TIMEOUT,
    MEDIA_FAILURE,
}

/**
 * @suppress
 */
fun LivekitModels.DisconnectReason?.convert(): DisconnectReason {
    return when (this) {
        LivekitModels.DisconnectReason.CLIENT_INITIATED -> DisconnectReason.CLIENT_INITIATED
        LivekitModels.DisconnectReason.DUPLICATE_IDENTITY -> DisconnectReason.DUPLICATE_IDENTITY
        LivekitModels.DisconnectReason.SERVER_SHUTDOWN -> DisconnectReason.SERVER_SHUTDOWN
        LivekitModels.DisconnectReason.PARTICIPANT_REMOVED -> DisconnectReason.PARTICIPANT_REMOVED
        LivekitModels.DisconnectReason.ROOM_DELETED -> DisconnectReason.ROOM_DELETED
        LivekitModels.DisconnectReason.STATE_MISMATCH -> DisconnectReason.STATE_MISMATCH
        LivekitModels.DisconnectReason.JOIN_FAILURE -> DisconnectReason.JOIN_FAILURE
        LivekitModels.DisconnectReason.MIGRATION -> DisconnectReason.MIGRATION
        LivekitModels.DisconnectReason.SIGNAL_CLOSE -> DisconnectReason.SIGNAL_CLOSE
        LivekitModels.DisconnectReason.ROOM_CLOSED -> DisconnectReason.ROOM_CLOSED
        LivekitModels.DisconnectReason.USER_UNAVAILABLE -> DisconnectReason.USER_UNAVAILABLE
        LivekitModels.DisconnectReason.USER_REJECTED -> DisconnectReason.USER_REJECTED
        LivekitModels.DisconnectReason.SIP_TRUNK_FAILURE -> DisconnectReason.SIP_TRUNK_FAILURE
        LivekitModels.DisconnectReason.CONNECTION_TIMEOUT -> DisconnectReason.CONNECTION_TIMEOUT
        LivekitModels.DisconnectReason.MEDIA_FAILURE -> DisconnectReason.MEDIA_FAILURE
        LivekitModels.DisconnectReason.AGENT_ERROR,
        LivekitModels.DisconnectReason.UNKNOWN_REASON,
        LivekitModels.DisconnectReason.UNRECOGNIZED,
        null,
        -> DisconnectReason.UNKNOWN_REASON
    }
}
