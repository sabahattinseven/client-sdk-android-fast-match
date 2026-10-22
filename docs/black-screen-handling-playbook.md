# Black screen at call start: diagnosis and detection design (OreglTV, 2026-10-13)

Audience: agents implementing the same behaviour in Ohhmegle. Both apps use the same
LiveKit Android fork (`2.29.0-fastmatch.7`, repo `~/Documents/LivekitFastMatch`), a
self-hosted OSS livekit-server with TURN/TLS and TCP fallback, and a near-identical call
stack: a singleton `LiveKitVideoCallManager` (androidMain) holding one persistent `Room`
with `keepLocalMediaOnDisconnect = true`, a per-call `VideoCallViewModel` obtained with
`koinInject()` (so `onCleared()` never runs), a matching ViewModel that owns the match ids
and the eager connect, and the `__CALL_ENDED__` data-channel signal plus a 20 s departure
grace in the manager. Reference implementation: the OreglTV working tree at
`~/AndroidStudioProjects/OreglTVMultiPlatform` (files listed in section 12).

Everything below was verified against the fork source and livekit-server source, then
reviewed adversarially (six review lenses, two refuters per finding, then a second round
on the fixes). Section 10 lists the defects those reviews found so they are not repeated.

---

## 1. The symptom and what it really was

Reported: roughly 1 in 15 random-match calls starts black. Own PIP preview and timer
work, no partner audio, no partner chat. Sometimes the call ends by itself after exactly
one minute; otherwise the user gives up.

Root cause, verified: not a library defect. The stock connect / subscribe / render path
is correct. Every variant was app behaviour:

1. **"Ends at exactly 60 s"** = the app's own `NO_PARTICIPANT_TIMEOUT_MS = 60_000`. The
   partner never entered the LiveKit room (app killed after accepting, token fetch or
   connect failure, early skip before the late arriver joined) and nothing reported that
   back: the partner's token failure called the cancel handler without writing anything,
   a connect failure went to "next match" without touching the match node, an early
   skipper sent no `__CALL_ENDED__` because it had no live peer yet.
2. **"Stuck forever"** = no watchdog once a participant was seen. `RemoteParticipantJoined`
   disarmed the only timer, and `TrackMuted`, `TrackStreamStateChanged`,
   `ConnectionQualityChanged`, `TrackSubscriptionFailed`, `ParticipantStateChanged` and
   `FailedToConnect` all fell into `else -> Unit`. The only remaining exits were the
   server-reported departure plus 20 s grace, `__CALL_ENDED__`, the SDK giving up after
   its 60 to 80 s reconnect loop, or the user.
3. **"Connected" too early.** The manager set `isConnected = true` when `Room.connect()`
   returned. That is the signaling join, not media: `RoomEvent.Connected` fires only when
   the subscriber peer connection reaches CONNECTED. The early flag disarmed the 20 s
   connect watchdog, started the timer pill and armed the 60 s timer against a call that
   had no media path at all.
4. No status UI (the renderer paints black) and no telemetry (release logging at Warn,
   SDK logging at Warn, Firebase Analytics dependency unused), so nothing distinguished
   the cases in the field.

Expect the same four in Ohhmegle: its `VideoCallViewModel` has the same 60 s constant
and its manager has the same event handling shape.

---

## 2. SDK and server facts the design depends on (fork 2.29.0-fastmatch.7)

Client (verify in `livekit-android-sdk/src/main/java/io/livekit/android/room/`):

- `Room.connect()` returns after the join response (`RTCEngine.joinImpl`), before ICE.
  `RoomEvent.Connected` is posted from `onEngineConnected`, i.e. when the primary
  (subscriber) peer connection reaches CONNECTED. `TrackSubscribed` can arrive during
  `setRemoteDescription`, before `Connected`.
- The engine reconnects only from a CONNECTED state. If the initial ICE never connects
  there is **no event at all**: no `FailedToConnect` (that one is signal-only), no
  `Disconnected`. The app must own that timeout.
- The first reconnect attempt is a **soft resume** that emits **no Room event**
  (`onEngineResuming`/`onEngineResumed` are no-ops in `Room`). `RoomEvent.Reconnecting`
  is posted only when the full reconnect branch starts (second attempt), typically after
  ICE-disconnect detection plus up to 10 s signal connect timeout. `Reconnected` is posted
  only after a full reconnect. A resume that completes while the engine was still
  CONNECTING never posts `Connected`.
- During our own full reconnect `Room.onFullReconnecting` posts a synthesised
  `ParticipantDisconnected` for every remote participant; after the rejoin they come back
  without a `ParticipantConnected`. The partner's own full reconnect produces a
  DUPLICATE_IDENTITY disconnect/connect pair on our side, milliseconds apart.
- `PeerConnectionState.DISCONNECTED` is deliberately not treated as disconnected by the
  SDK; only FAILED/CLOSED are (a dead link reaches FAILED after ~15 s).
- `Track.getRTCStats()` and `Room.getSubscriberRTCStats(callback)` issue a native stats
  request. The fork made the await **non-cancellable on purpose**: a report delivered
  after the peer connection is disposed is the native crash class the fork hardened
  against. Every teardown path must cancel **and join** any polling job before
  `room.disconnect()` / `room.release()` starts. `Room.getSubscriberRTCStats` always
  invokes the callback: a closed or missing transport gets an empty report at once.
- `Room.reconnectPolicy` is assignable per connect (`DefaultReconnectPolicy(...)`);
  the SDK default budget is about 60 s.
- `RemoteParticipant.unpublishTrack -> track.stop()` clears all sinks on a remote video
  track; a `VideoSink` added with `addRenderer` sees every decoded frame on the decoder
  thread.
- Opus DTX still emits a packet about every 400 ms, so an unmuted mic keeps the inbound
  `packetsReceived` counter growing even in silence. A **muted** track's packets are
  dropped by the SFU, so its counters freeze: a frozen counter on a muted track means
  nothing.
- Register network callbacks once per process (Android caps them at 100).

Server (OSS livekit-server, constants unchanged since v1.5.3):

- A peer that dies or loses network after ICE connected is removed about 20 s later
  (pion disconnected 10 s + failed 5 s + cleanup), `disconnect_reason=CONNECTION_TIMEOUT`.
  A peer killed before ICE connected is removed immediately (`SIGNAL_CLOSE`). A peer whose
  ICE never starts is removed at 60 s.
- A remote participant's `ConnectionQuality` goes POOR within 5 to 10 s and **LOST within
  10 to 15 s** of its RTP+RTCP stopping; a healthy call never shows LOST. A dead publisher
  produces **no** `StreamState PAUSED`, mute or unpublish.
- Signal ping 5 s / timeout 15 s; liveness is ICE-driven only. The SFU pauses a video
  layer (StreamState PAUSED) when the subscriber's downlink estimate is too low; audio is
  never paused.
- pion's ICE agent sends STUN keepalive requests on the selected pair only when it has
  not heard from us for ~2 s, i.e. exactly during our own uplink outage. libwebrtc pings
  the selected pair every ~2.5 s regardless of media traffic.

Android:

- A backgrounded app keeps publishing audio (silence) but loses the camera, so the
  partner sees a frozen frame with live audio. Firebase Realtime Database does **not**
  close its socket on backgrounding unless `setAutomaticResourceManagementEnabled(true)`
  was called (both apps leave it off), so `onDisconnect` hooks fire only on real socket
  loss or process death.

---

## 3. Design overview

Three layers, each with one job:

| Layer | Owner | Job |
|---|---|---|
| Manager (androidMain) | `LiveKitVideoCallManager` | Observe the SDK and the device, maintain a replayable `RemoteMediaState` snapshot, run the media-liveness rule and the departure/LOST graces, end a random-match call only with corroborated evidence. |
| ViewModel (commonMain) | `VideoCallViewModel` | Watchdogs for "no participant" and "participant but no media", the partner's explicit signal, the derived overlay status, exactly one `video_call_end` telemetry event per call. |
| Explicit partner signal (commonMain + backend) | `RandomMatchCallSession` + repository | Each peer reports `joining / joined / left / dropped` on a tiny per-match node outside the handshake node; the server writes `dropped` on socket loss. |

Guiding rule, non-negotiable: **a healthy call is never ended by app logic**. Every end
needs a positive reason, every timer pauses during our own outage, our own outage is
never attributed to the partner, muted tracks never count as dead, and all auto-ends are
gated to the random-match profile (paid or direct calls keep their legacy timing).

---

## 4. Manager: state and rules

### 4.1 `RemoteMediaState` (data class, exposed as `StateFlow`, written only via `update {}`)

```
roomJoined            signal join succeeded (connect() returned); not yet media
mediaConnected        RoomEvent.Connected, or first remote media arrived
participantPresent    a remote participant is (or was) in the room this call
participantActive     ParticipantStateChanged -> ACTIVE (server has its media path)
audioSubscribed / videoSubscribed
audioMuted / videoMuted   from TrackMuted/TrackUnmuted of the remote MICROPHONE/CAMERA
firstFrameSeen        first decoded frame of the remote video track
departed              a departure grace is running (server departure or quality LOST)
departureReported     the running grace was started by ParticipantDisconnected, not LOST
mediaStalled          every unmuted subscribed track silent >= 3 s (overlay)
videoStalled          video frozen >= 3 s while audio is alive (overlay only)
localNetworkLost      the device has no internet-capable network
localTransportStalled no STUN response on our subscriber transport for 6 s
streamState, subscriptionFailed, remoteLostCount, lostGraceIgnoredCount,
mediaResumedAfterMsMax, remoteLeaveReason      telemetry
```

Plus `isReconnecting: StateFlow<Boolean>` (true between `Reconnecting` and
`Reconnected`), `remoteLastFrameAgeMs()` and `remoteLastAudioAgeMs()`, and
`connect(url, token, profile: ConnectProfile)` with `enum ConnectProfile { Default, RandomMatch }`.

### 4.2 "Connected" gate

- After `Room.connect()` returns: set `roomJoined = true` only. Keep `isConnecting = true`
  so the connect/startPreview/leaveCall guards still treat it as a call.
- `_isConnected = true` on `RoomEvent.Connected` **or** on the first remote media (decoded
  frame or inbound audio packets) via an idempotent `markMediaConnected()` that checks
  `roomJoined` first (a late frame after teardown must be rejected).
- `leaveCall()` keys its "live peer" check on `roomJoined` (superset of the old flag) so
  the `__CALL_ENDED__` flush is sent at least as often as before; the flush is wrapped in
  `withTimeoutOrNull(1_000)` because it can block for 20 s when the publisher never
  connected.
- `reconnectPolicy`: `DefaultReconnectPolicy(maxReconnectionTimeout = 20.seconds)` for
  `RandomMatch`, `DefaultReconnectPolicy()` for `Default`, re-assigned on every connect
  because the Room is shared across matches.

### 4.3 Remote media liveness (the rule that catches a dead partner in ~10 s)

Inputs, written from the threads that produce them (volatile longs):

- Video: a `VideoSink` attached to the remote video track in `TrackSubscribed` (and in
  the "missed track" scan after connect), kept for the whole call. Every `onFrame` writes
  `lastRemoteFrameAtMs`; the first sets `firstFrameSeen`. The sink only touches volatile
  fields, the state flow and the logger; never the Room, tracks or the connect mutex. It
  has an `AtomicBoolean active` so an in-flight frame during teardown is a no-op.
- Audio: a 1 s liveness job reads the remote audio track's `inbound-rtp packetsReceived`
  via `track.getRTCStats()` on IO; a grown counter writes `lastRemoteAudioAtMs`. The
  baseline is keyed on the track object (a re-subscribed track restarts at 0).
- Our own transport: the same tick calls `room.getSubscriberRTCStats` (awaited with a
  plain `suspendCoroutine`, non-cancellable like the audio poll), finds the `transport`
  stats' `selectedCandidatePairId` (fallback: the busiest nominated/succeeded
  `candidate-pair`) and reads **`responsesReceived` only**. Growth, or a new pair id (ICE
  restart), writes `lastTransportAliveAtMs`. Do not count `requestsReceived`: the SFU
  pings us precisely when it stops hearing from us, which would read as "alive" during
  our own uplink outage.

Each tick, considering only subscribed **unmuted** tracks whose clock has started:

- `minAge >= 3 s` -> `mediaStalled = true` (overlay "Connection to your partner was
  interrupted…"). Video alone frozen with audio alive -> `videoStalled` (overlay only).
- `minAge >= 10 s` **and** media-connected **and** participant present **and** not
  reconnecting **and** not `localNetworkLost` **and** not `localTransportStalled` **and**
  the last STUN response is **at most 4 s old** -> emit `RemoteParticipantLeft` with
  reason `remote_media_lost`. Random-match profile only; a direct call only shows the
  stall. If the transport probe never produced a reading on this call, end anyway but log
  a Warn line (`ending on remote media stall without a transport liveness reading`) so a
  device where the probe does not work is visible.
- Clock resets (fresh 10 s budget for the partner): on `Reconnected`, on local network
  recovery, on transport recovery (stalled -> alive), on `TrackUnmuted` of that track. A
  track that is unsubscribed or whose participant left gets its clock zeroed, not aged.

Why it is safe: a live unmuted mic always advances the audio counter (DTX refresh
packets); a live unmuted camera always delivers frames; muted tracks are excluded; 10 s is
far above handoff blips; the decision pauses during every form of our own outage and
needs positive proof that our path to the SFU works right now.

### 4.4 Departure and LOST graces (random match only for LOST)

- `ParticipantDisconnected` -> `departed = true`, `departureReported = true`, 20 s grace,
  then `RemoteParticipantLeft(departure_grace)`. Cancelled by a same-identity
  `ParticipantConnected`, `TrackSubscribed`, `__CALL_ENDED__`, `Reconnected`.
- `ConnectionQualityChanged(remote, LOST)` while media-connected and no grace running ->
  the same 20 s grace with `departureReported = false`; on expiry it is **ignored** when
  any remote media is at most 5 s old (counted in `lostGraceIgnoredCount`), otherwise
  `RemoteParticipantLeft(quality_lost)`. Any non-LOST quality report cancels it;
  `Reconnecting` cancels it (our own connection is the one in trouble).
- The grace loop re-arms (waits another full period) while `localNetworkLost`,
  `isReconnecting`, or (random match) `localTransportStalled`; after the delays it returns
  if `roomJoined` is false (stale job of a torn-down call).
- `emitRemoteParticipantLeft(reason)` is the single emission point: at most once per
  call, records `remoteLeaveReason`, cancels graces. Reasons: `call_ended_signal`,
  `departure_grace`, `quality_lost`, `remote_media_lost`, `local_disconnected:<reason>`.

### 4.5 Local outage detection

- One `ConnectivityManager.registerNetworkCallback` for `NET_CAPABILITY_INTERNET`,
  registered once per process; `localNetworkLost = availableNetworks.isEmpty()`. On
  recovery restart the media clocks. This misses a Wi-Fi to LTE handoff when cellular was
  already registered and a dead-but-associated Wi-Fi; that is what the transport probe
  (4.3) is for.
- `localTransportStalled` flips after 6 s without a STUN response and clears on the next
  response (restarting the clocks). It drives the "Reconnecting…" overlay and pauses every
  partner-side rule.

### 4.6 Event handling table (random match)

| Event | Action |
|---|---|
| `TrackSubscribed` video | store track, attach sink, `videoSubscribed`, `videoMuted = publication.muted`, `participantPresent`, cancel grace, ensure liveness job |
| `TrackSubscribed` audio | remember track for stats, `audioSubscribed`, `audioMuted`, `participantPresent`, cancel grace, ensure liveness job |
| `TrackUnsubscribed` | clear the track, detach sink, zero its clock, clear `xSubscribed` |
| `Connected` | `_isConnected`, `mediaConnected`; one-shot camera publish retry if no CAMERA publication |
| `ParticipantConnected` | `participantPresent`, `departed = false`, cancel grace on same identity, emit `RemoteParticipantJoined` |
| `ParticipantDisconnected` | detach sink, forget tracks, zero clocks, `departed`, start grace (keep the liveness job running: it idles with no track and the teardown join relies on its reference) |
| `ParticipantStateChanged` | `participantActive` |
| `ConnectionQualityChanged` | LOST grace / cancel (see 4.4), `remoteLostCount` |
| `TrackMuted/Unmuted` | `audioMuted`/`videoMuted`; on unmute restart that clock |
| `TrackStreamStateChanged` (camera) | `streamState` telemetry |
| `TrackSubscriptionFailed` | `subscriptionFailed` telemetry |
| `DataReceived` | `__CALL_ENDED__` on topic `system` -> `RemoteParticipantLeft`; anything else is chat (old peers render unknown payloads as chat, so never add new payloads) |
| `Reconnecting` | `isReconnecting = true`, cancel a LOST grace |
| `Reconnected` | cancel grace, restart clocks, clear `departed/departureReported/mediaStalled/videoStalled`, **then** `isReconnecting = false` (observers keyed on "not reconnecting" must never see the synthesised departure), re-scan tracks |
| `Disconnected` (unexpected) | existing teardown; cancel and join the liveness job before releasing the dead room |

### 4.7 Teardown discipline (native crash class)

Before every `room.disconnect()` or `room.release()`, in this order: cancel the event
collector, set `roomJoined = false`, cancel **and join** the liveness job (bounded 1 s),
detach the sink, null the remembered tracks, then disconnect. The liveness job must only
be started on the manager scope (event collector and the post-connect scan, which hops to
`Dispatchers.Main.immediate` for that reason) and only while `roomJoined`; nothing else
may stop it, so the reference the join relies on is never dropped.

---

## 5. ViewModel: watchdogs, partner signal, overlay

All collectors are registered in a `collectorJobs` list cancelled by `reset()`, with an
`isDisposed` check at the top of each; `reset()` also cancels the connect job. Every
auto-end applies to the random-match call type only; direct calls keep 60 s.

| Timer | Random match | Direct | Starts | Cancelled by | Expiry |
|---|---|---|---|---|---|
| Connect watchdog | 20 s | 20 s | `connect(token)` | `isConnected` (media) | `disconnect("ice_timeout")` if `roomJoined`, else `"connect_timeout"` |
| Phase A: no participant | 15 s | 60 s | `isConnected` | `participantPresent` | random: re-arm while our link is down, else `no_participant_timeout`; direct: unconditional (legacy) |
| Phase B: participant, no track | 15 s | overlay only | first `participantPresent` (flag, armed once per call) | any subscribed track (muted counts), a chat message, `departed` | `no_remote_media_timeout` (random only) |
| Video deadline | 15 s | 15 s | first `participantPresent` | `firstFrameSeen`, `videoMuted`, `departed` | overlay "camera isn't available"; never ends |
| Partner `left` | immediate | n/a | Firebase | | `partner_left` / `partner_left_before_join` |
| Partner `dropped`, not in room | 5 s | n/a | Firebase | `joining`/`joined` rewrite | `partner_dropped_before_join`, only once **we** are media-connected |
| Partner `dropped`, in room | 3 s checks | n/a | Firebase | rewrite, fresh media (<= 3 s), 60 s stale | `partner_dropped` after **two consecutive** checks with `departureReported` or `mediaStalled` |
| Black-start report | 5 s | 5 s | `isConnected` | | telemetry only |

Phase A measures its window with a monotonic clock, polls every second and re-reads the
call type's window at verdict time (an instance that observed the media connect before it
was configured as a direct call must still give the direct call its full window).

Verdict helpers are pure functions in `RemoteCallStatus.kt` with a commonTest truth
table; keep them pure so the precedence is unit-tested:

```
noParticipantVerdict:  !connected || ending -> StandDown; present || departed -> StandDown;
                       reconnecting || localNetworkLost || localTransportStalled -> ReArm; else End
noRemoteMediaVerdict:  !randomMatch -> StandDown; audio || video subscribed -> StandDown;
                       chatSeen || departed -> StandDown; our outage -> ReArm; else End
```

Overlay status precedence (`deriveRemoteStatus`), first match wins:

```
!isConnected                                   Connecting
reconnecting || localNetworkLost
             || localTransportStalled          Reconnecting
departed || partnerSignalLost                  PartnerReconnecting
mediaStalled                                   PartnerLost ("Connection to your partner was interrupted…")
!participantPresent                            WaitingForPartner
videoMuted                                     PartnerCameraOff
videoStalled                                   PartnerVideoPaused
!firstFrameSeen && deadlinePassed              PartnerNoVideo ("camera isn't available")
!firstFrameSeen                                PartnerStartingVideo
else                                           Live (no overlay)
```

The overlay is a translucent scrim with spinner, text and an optional "Tap End Call to
skip" hint (random match only), mounted between the video and the controls (zIndex 1,
controls 2, PIP 3), with **no pointer handling** so the slideable controls keep their
gestures, hidden for `Live` and while `isEnding`, and lifted into the upper half of the
screen so the chat list cannot cover it.

Zombie safety: `disconnect()` and the insufficient-coins end return when `isDisposed`;
the connect retry rethrows `CancellationException` and checks `isDisposed` after its
delay; the teardown coroutine never waits for the Firebase duration write (that runs on
its own coroutine with a captured state snapshot), calls `leaveCall()` immediately, and
re-checks `isDisposed || trace !== capturedTrace` after it before touching the call
session or navigating.

---

## 6. Explicit partner signal (`matchCalls/{matchId}/{uid}`)

Purpose: the room cannot tell "never joined" from "slow" nor "process died" from "brief
network loss". Each peer therefore reports its own side on a node only it may write; the
server writes `dropped` through an `onDisconnect` hook. Old app versions never write it;
a missing or unreadable node is `Unknown` and means **no information, never "gone"**.

```
matchCalls/{matchId}/{uid}: { state: joining|joined|left|dropped, v: 2, at: ServerValue.TIMESTAMP }
```

Rules (Firebase RTDB), to deploy before the app ships; check that no ancestor grants
`.write` (rules cascade downwards):

```json
"matchCalls": { "$matchId": { "$uid": {
  ".read": "auth != null",
  ".write": "auth != null && $uid === auth.uid",
  ".validate": "newData.hasChildren(['state','v','at']) && newData.child('state').isString() && newData.child('state').val().matches(/^(joining|joined|left|dropped)$/) && newData.child('v').isNumber() && newData.child('at').isNumber()"
}}}
```

Semantics and ordering (all enforced by `RandomMatchCallSession` + the repository):

- `begin(matchId, me, other)` at the Matched transition, **before** warm-up, token and
  eager connect, so the call screen never composes against a stale snapshot. It resets
  the partner snapshot synchronously, then (on the worker) awaits
  `onDisconnect().setValue(dropped)` and only then writes `joining`.
- `markJoined(matchId)` on media connect (re-arms the on-disconnect, then writes
  `joined`); `markLeft(matchId)` from `disconnect()`; `end()` on every exit path of the
  matching flow (next, end, cancel, token failure, background teardown, cleared).
- `left` is written first, then the on-disconnect is cancelled (a death in between leaves
  `dropped`, which still releases the partner).
- All writes and per-session jobs go through **one worker coroutine** draining a channel
  in submission order: a `joined` issued before a `left` can never land after it; `left`
  is final per match; marks are scoped by match id so a stale ViewModel cannot mark a
  newer match; a write not acknowledged in 10 s is skipped; the worker survives any
  throwable except its own cancellation.
- Re-arm after a Firebase reconnect only on a real `.info/connected` false -> true
  transition (the value delivered on subscription is not a reconnect).
- `begin()` for the match that is already live is a no-op; a `begin()` whose listener was
  cancelled meanwhile is followed by `end()`.
- **Never write under the handshake node** (`matches/{matchId}` in OreglTV): its
  whole-node observer stays collected for the entire call and re-runs the Matched branch
  on both peers.

Consumer rules are in the table of section 5. `dropped` is deliberately weak evidence:
a short Firebase-only socket loss produces it too, and the server may execute an **old**
socket's hook long after the partner reconnected and rewrote `joined`. Hence: no end on
`dropped` alone while a participant is present; corroboration must be the server-reported
departure (`departureReported`, never a LOST-started grace) or a media stall, on two
consecutive 3 s checks; fresh media withdraws it; an uncorroborated `dropped` is dropped
after 60 s.

If Ohhmegle's matching backend is not Firebase, the same contract needs a channel with a
server-side disconnect hook (Supabase Realtime presence `leave` on socket loss would do)
and the same four states; keep the "Unknown means nothing" rule for old peers.

---

## 7. Telemetry

`video_call_end`, exactly once per call (from `disconnect(reason)`, the insufficient-coins
end, `reset()` as `screen_disposed` or the reason the matching flow noted, and
`superseded` when an instance is reused with a new token). Parameters (24, Firebase allows
25): `call_type`, `reason`, `remote_leave_reason`, `duration_s`, `t_connect_ms`,
`t_media_connected_ms`, `t_participant_ms`, `t_first_track_ms`, `t_first_frame_ms`,
`participant_present`, `audio_subscribed`, `video_subscribed`, `first_frame_seen`,
`remote_flags` (bitmask: present 1, active 2, audio 4, video 8, audio_muted 16,
video_muted 32, first_frame 64, departed 128, media_stalled 256, subscription_failed 512,
black_start 1024, was_connected 2048, adopted_call 4096), `stream_state`,
`remote_lost_count`, `lost_grace_ignored`, `media_resumed_after_ms`, `last_frame_age_ms`,
`last_audio_age_ms`, `local_reconnects`, `chat_received`, `partner_call_state`,
`app_version`. Timings are clamped to >= 0 and -1 means never.

Reasons: `user_confirmed_exit`, `remote_participant_left` (see `remote_leave_reason` for
what it really was), `partner_left`, `partner_left_before_join`, `partner_dropped`,
`partner_dropped_before_join`, `partner_canceled`, `no_participant_timeout`,
`no_remote_media_timeout`, `connect_timeout`, `ice_timeout`, `connect_failed`,
`insufficient_coins`, `screen_disposed`, `superseded`.

`video_call_black_start` once per call at 5 s after media connect while still waiting
(`stage` = the overlay status name). `LiveKit.loggingLevel = INFO` in release so the
SDK's reconnect lines reach logcat/Crashlytics breadcrumbs; raise every end-reason,
watchdog, grace, stall and publish-state log to Warn.

Tune `REMOTE_MEDIA_STALL_MS` (10 s), the 15 s windows and the 20 s grace only from the
`reason` and `media_resumed_after_ms` distributions.

---

## 8. Publisher-side hygiene (cheap, do it too)

- Use the Boolean results of `publishVideoTrack`/`publishAudioTrack` instead of assuming
  success; on `Connected` without a CAMERA publication retry the direct publish once (not
  the `setCameraEnabled` fallback, which can create a second camera track).
- Log the publish state line at Warn.
- Never `unpublishTrack` on a connected room (the 2.27 SIGABRT trigger); mute instead.

---

## 9. Expected outcomes after the change

| Scenario | Before | After |
|---|---|---|
| Partner never entered the room | 60 s | 1 to 2 s (`left`), 5 s (`dropped`), 15 s fallback |
| Partner's app killed mid-call | 40 s or never | ~7 s (dropped + stall), 10 s worst case |
| Partner present, never sends media | never | 15 s |
| Partner camera failed, audio live | never, spinner | call continues, "camera isn't available" at 15 s |
| Our own outage | often blamed on the partner | "Reconnecting…", never a false end; SDK reconnect decides within ~25 s |
| Our media path never connects | never | 20 s `ice_timeout` |

---

## 10. Defects the reviews found: do not repeat them

1. Auto-ends without a profile gate ended direct calls -> gate every manager end and the
   LOST grace on `lastProfile == RandomMatch`, and Phase B/stall ends on the call type.
2. A backgrounded partner (silence audio, frozen video) must not be ended -> the
   `videoStalled` overlay-only state.
3. A silent SDK soft resume read as partner death -> `localNetworkLost` guard, and because
   that misses handoffs with a pre-registered cellular network and dead-but-associated
   Wi-Fi, the transport probe with positive proof (STUN response <= 4 s old) before any
   `remote_media_lost`.
4. Counting the SFU's STUN requests made the probe read "alive" during our own uplink
   outage -> count `responsesReceived` only.
5. A cancellable wait around the stats callback (`withTimeoutOrNull` +
   `suspendCancellableCoroutine`) let a teardown join return with a native request still
   pending -> plain `suspendCoroutine`, bounded by the teardown join, never abandoned.
6. The liveness job started from the post-connect scan on the caller's IO thread and from
   the Main event collector at the same time -> orphan job never joined. Start it only on
   the manager scope (hop to Main) and only while `roomJoined`.
7. Cancelling the liveness job at `ParticipantDisconnected` dropped the reference the
   teardown join needs -> let it idle.
8. `Reconnected` flipped `isReconnecting = false` before clearing the synthesised
   departure -> clear state first, flag last.
9. `dropped` plus any `departed` ended calls on transient departures (LOST, the partner's
   own reconnect flap, our reconnect) and `dropped` is sticky -> `departureReported`
   (server departures only), two-tick corroboration, 60 s staleness, before-join ends only
   once we are media-connected.
10. The teardown coroutine awaited an unbounded Firebase write before `leaveCall()`; a
    reset instance then tore down the next call -> leave immediately, write on its own
    coroutine, re-check ownership after the suspension.
11. A reset (zombie) ViewModel's connect retry could call `disconnect("connect_failed")`
    and write `left` for the next match -> `isDisposed` guards on every end path, keep the
    connect job and cancel it in `reset()`, rethrow `CancellationException`, scope marks by
    match id.
12. Phase A chose its window at arm time, so an instance that saw the media connect
    before `configureAsDirectCall()` armed 15 s for a direct call -> window read at
    verdict time; wall clock replaced by a monotonic clock.
13. Phase B stood down on the audio track, so an audio-only partner showed "starting
    their video…" with a spinner forever -> separate overlay-only video deadline.
14. Firebase session: a mutex serialised writes but did not order them (`joined` could
    land after `left`), the re-arm fired on the subscription's initial value (duplicate
    `joining` every match), fields were mutated from several threads, `left` was written
    after cancelling the on-disconnect, the worker could die on a non-Exception throwable,
    `begin()` for the same match wrote `left` for a live call -> the single-worker design
    in section 6.
15. "Tap End Call to skip" on paid calls; partner-blaming text for any inbound stall; chat
    bubbles covering the status text -> hint gated on call type, neutral wording, status
    lifted.
16. A late handshake `canceled` during the call ended it without a reason ->
    `noteEndReason("partner_canceled")` / `consumeEndReason()` through the session.
17. New strings only in the base locale -> translate the ten `video_call_status_*` keys.

---

## 11. Verification checklist (two phones, new build on both unless stated)

1. commonTest truth table for the overlay precedence and both verdicts (muted tracks never
   end; our outage re-arms; departed stands down; deadline reaches `PartnerNoVideo`).
2. Partner force-stops before joining -> re-match in ~5 s (`partner_dropped_before_join`);
   with the database rule removed -> 15 s fallback and one Warn line per match.
3. Partner force-stops mid-call -> "partner is reconnecting", end in ~7 s
   (`partner_dropped`) or 10 s (`remote_media_lost`).
4. Partner airplane mode 5 s then back, five times -> overlay appears and clears, zero
   ends, `media_resumed_after_ms` about 5000. Airplane mode 20 s -> end at ~10 s.
5. Partner mutes mic and camera -> no end, "camera off". Partner backgrounds 5 s ->
   survives; 15 s -> ends with `remote_media_lost`.
6. Partner taps Next -> end < 1 s. Partner's camera publish disabled (test build) ->
   "camera isn't available" at 15 s, call continues with audio. Publish nothing ->
   `no_remote_media_timeout` at 15 s, a chat message cancels it.
7. Our airplane mode 5 s -> "Reconnecting…", no end; 20 s+ -> ends via the SDK
   (`local_disconnected`). Walk out of Wi-Fi range with cellular on -> no `remote_media_lost`;
   logcat shows the STUN-response hold line, then recovery.
8. Partner on the previous release (no `matchCalls` writes) -> no stray chat bubbles,
   `partner_call_state = unknown`, kill/airplane scenarios still end in ~10 s.
9. Twenty healthy calls over Wi-Fi and LTE plus ten with 3 s handoffs -> zero watchdog,
   liveness or LOST ends; no new SIGSEGV/SIGBUS; no `getStats` after dispose in logcat;
   the line "ending on remote media stall without a transport liveness reading" must not
   appear on a device where stats work.
10. Rapid Next x20 -> only the live ViewModel instance calls `disconnect`, exactly one
    `video_call_end` per call in Analytics DebugView.
11. Direct/paid calls: 60 s window unchanged, default reconnect policy logged, overlay and
    telemetry present, `ice_timeout` at 20 s when media never connects (deliberate).

---

## 12. Reference implementation (OreglTV working tree, uncommitted on 2026-10-13)

```
composeApp/src/commonMain/.../domain/manager/VideoCallManager.kt        contract: ConnectProfile, RemoteMediaState, isReconnecting, age accessors
composeApp/src/androidMain/.../platform/LiveKitVideoCallManager.kt     sections 4.1-4.7 (frame sink, liveness tick, transport probe, graces, teardown)
composeApp/src/commonMain/.../presentation/videocall/RemoteCallStatus.kt pure status derivation + verdicts
composeApp/src/commonMain/.../presentation/videocall/VideoCallViewModel.kt watchdogs, partner signal, telemetry, zombie guards
composeApp/src/commonMain/.../presentation/videocall/components/RemoteStatusOverlay.kt overlay
composeApp/src/commonMain/.../domain/manager/RandomMatchCallSession.kt  single-worker Firebase session
composeApp/src/commonMain/.../data/repository/MatchCoordinationRepository.kt node writes/reads, .info/connected
composeApp/src/commonMain/.../domain/model/PartnerCallState.kt          states
composeApp/src/commonMain/.../domain/analytics/CallAnalytics.kt + androidMain/.../platform/FirebaseCallAnalytics.kt
composeApp/src/commonTest/.../presentation/videocall/RemoteStatusDerivationTest.kt 31 tests
docs/match-call-state-rules.md                                          node contract, rule, fallback behaviour, checklist
```

Suggested order for Ohhmegle: (1) connected gate + `RemoteMediaState` + frame sink + audio
poll + transport probe + liveness rule in the manager, with the teardown join; (2)
ViewModel watchdogs, verdict functions and tests, overlay; (3) telemetry; (4) the explicit
partner signal on whichever realtime backend Ohhmegle's matchmaker uses; (5) device
checklist. Keep the random-match-only gating from step one.
