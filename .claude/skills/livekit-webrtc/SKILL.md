---
name: livekit-webrtc
description: WebRTC contracts specific to the LiveKit Android SDK codebase - RTC
  threading rules, publisher/subscriber peer connection roles, signaling flow,
  reconnect/ICE-restart behavior, track publication/disposal lifecycle, data
  channel constraints, the audio recorder gate, session teardown and failure
  containment. Use before modifying anything under io.livekit.android.room,
  io.livekit.android.webrtc, or track/participant code, or when reviewing such
  changes.
metadata:
  author: LiveKit Android SDK project (distilled from codebase at v2.27.0)
---

# LiveKit Android SDK — WebRTC contracts

These are the load-bearing rules of this codebase. They are enforced mostly by
convention, not by lint — violating them compiles fine and fails at runtime as
deadlocks, native crashes, or leaked native resources. File paths are relative to
`livekit-android-sdk/src/main/java/io/livekit/android/`.

## 1. RTC threading contract

All PeerConnection-family API calls (PeerConnection, tracks, senders, transceivers,
data channels, factory) must run on the single RTC thread via the helpers in
`webrtc/peerconnection/RTCThreadUtils.kt`:

- `executeOnRTCThread(token) { }` — fire-and-forget. An exception the action throws is
  reported and logged (site `"RTCThread"`), never thrown.
- `executeBlockingOnRTCThread(token) { }: T?` — blocking; **returns null if the
  token is disposed**. Null means "skipped", not "failed" — callers must supply a
  fallback (e.g. `?: IceConnectionState.CLOSED`).
- `launchBlockingOnRTCThread(token) { }: T?` — suspending variant, same null rule.

Rules:
- Every call needs an `RTCThreadToken`, obtained via Dagger constructor injection
  (provided in `dagger/RTCModule.kt`). The token tracks whether the underlying
  `PeerConnectionFactory` is disposed. Never invent your own token;
  `LibWebrtcInitializationThreadToken` is reserved for factory creation only, and
  `MockRTCThreadToken` for tests.
- The helpers run the action inline if already on the RTC thread (deadlock guard),
  so nesting is safe; re-dispatching manually is not.
- Use the **double-checked disposed/closed pattern**: check `isDisposed`/`isClosed`
  before hopping to the RTC thread AND again inside the hop. Canonical examples:
  `Track.withRTCTrack` (room/track/Track.kt) and
  `PeerConnectionTransport.executeRTCIfNotClosed`.
- In multi-step suspend flows, re-check `isClosed` between every await (see
  `RTCEngine.onServerOffer`).
- Objects obtained from a PeerConnection (transceivers, senders, receivers) are
  **transient** — never cache them; look them up by id via the wrappers in
  `webrtc/peerconnection/PeerConnectionResource.kt` each time.
- `configurationLock` in RTCEngine must be taken on the RTC thread (deadlock risk
  otherwise); `negotiatePublisherMutex` serializes publisher negotiation.
- The cross-thread "session closed" signals are `RTCEngine.isClosed` (volatile; true
  from the start of `close()`/`switchSession()` until a join opens the next session; a
  full reconnect neither sets nor clears it) and `RTCEngine.isPublishable`
  (`!isClosed && publisher != null`). Not `connectionState` (close sets it last), and
  never `signalSessionState.ended` (true during every connect, resume and switch).
- Never call `MediaStreamTrack.id()`/`kind()` off the RTC thread on a track that is
  published or remote: another thread may dispose it (the metrics crash). Local tracks:
  `Track.rtcTrackId`. Remote tracks: the wrapper class gives the kind
  (`is livekit.org.webrtc.AudioTrack`/`VideoTrack`). Anything else: `withRTCTrack`.
- There is no automated check for any of this. Review thread-safety manually.

## 2. Peer connection roles

Two peer connections, created in `RTCEngine.configure()` (room/RTCEngine.kt):

- **Publisher** (client → server media): the **client creates offers**. Negotiation
  is automatic — adding a transceiver triggers
  `PublisherTransportObserver.onRenegotiationNeeded` → `negotiatePublisher()`.
  **Do not call negotiate manually after adding tracks.** Offers are debounced
  (20 ms), serialized by `offerLock`, and carry a monotonically increasing
  `offerId` (0 reserved for legacy); stale answers are dropped by comparing ids.
- **Subscriber** (server → client media): the **server creates offers**, client
  answers (`RTCEngine.onServerOffer`). Distinguished at construction: publisher
  gets a non-null `PeerConnectionTransport.Listener` (its `onOffer` sends to the
  signal client); subscriber gets null.
- In `subscriberPrimary` mode (set by the server in JoinResponse), the subscriber
  connection drives `connectionState`; publisher failure only triggers reconnect.
- ICE candidates are trickled both ways via SignalClient; incoming candidates are
  buffered in `PeerConnectionTransport.pendingCandidates` until a remote
  description is set (and while `restartingIce`).
- SDP is munged before `setLocalDescription` (SVC dependency-descriptor extension,
  `x-google-*` bitrates). Any new munging must keep the fallback contract of
  `setMungedSdp`: if the munged SDP fails to apply, retry with the unmodified SDP.
- `PeerConnectionState.DISCONNECTED` is **not** treated as disconnected (it can
  self-recover); only FAILED/CLOSED count — see `webrtc/PeerConnectionExt.kt`.

## 3. Signaling (SignalClient)

`room/SignalClient.kt` is a protobuf-over-WebSocket client (`/rtc` endpoint).

- Outbound requests are **queued** until `onPCConnected()` except types in
  `skipQueueTypes` (SYNC_STATE, TRICKLE, OFFER, ANSWER, SIMULATE, LEAVE), which
  bypass the queue. Inbound responses buffer until `onReadyForResponses()`.
  `connect()` keeps the queue (`close(…, shouldClearQueuedRequests = false)`), so a
  request queued after a session's close is replayed into the next session: a
  cancelled or closing caller must queue nothing.
- Every WebSocket callback discards frames from a stale socket
  (`webSocket != currentWs`). Preserve this check in any new handler.
- Both collectors (`SignalClient.responses`, `SignalClient.requests`) contain failures
  per message (section 8, "Failures"): a message that cannot be handled or sent is
  dropped and reported. It must neither end the collector (the session stalls
  silently) nor reach a thread handler.
- `connect()` starts with `ensureActive()`: a cancelled caller (a reconnect job whose
  session closed) neither opens a socket nor closes the one in use.
- Use `withDeadline`, never `withTimeout` — enforced by the project detekt rule
  (livekit-detekt-rules `NoWithTimeout`).

## 4. Reconnect / ICE restart

`RTCEngine.reconnect()` — two modes, decided per attempt:

- **Resume (soft)**: first DEFAULT attempt. Keeps peer connections; sets
  `RESUMING`, `subscriber.prepareForIceRestart()`, signal `reconnect()`, updates
  RTC config from ReconnectResponse, then (if anything was published) renegotiates
  the publisher with the `IceRestart=true` constraint. After resume, Room sends
  `SyncState` (subscription intent uses `isDesired`, not `isSubscribed`, to avoid
  a race) and replays buffered reliable data — always `duplicate()` a ByteBuffer
  before resending; `DataChannel.send` drains it. The SyncState goes through
  `resyncResumedSession()`: any exception fails the attempt, so the next one is full.
- **Full**: any retry after the first, or when the server's LeaveRequest says
  RECONNECT. Tears down both peer connections (`closeResources`, fixed order: drain
  offer and stats → listeners → data channels → publisher → subscriber → recorder →
  signal client), rejoins (`joinImpl(reopenSession = false)`: a rejoin never reopens a
  session a close or switch began closing), and `republishTracks()`.
- Backoff comes from `ReconnectPolicy` (room/network/DefaultReconnectPolicy.kt);
  hard caps: 30 retries, 60 s total, 20 s ICE-connect wait. Region failover kicks
  in from retry 1. The policy is called through `nextRetryDelay()`: a policy that
  throws gives up.
- The job acts only on the session it was launched for (`sessionScope`, captured at
  launch). Full reconnect: it calls the `onTransportClosing` hook only while
  `isOpenSession(sessionScope)`; `ensureSessionOpen()` (`ensureActive()`, and a
  CancellationException once `isClosed`) before the drain, before `closeResources` and
  before `onFullReconnecting()`; `closeResources(…, ReconnectOwner(scope, job))`
  releases the recorder and closes the socket only under `lockSessionLifecycle(job)`
  and while `isOpenSession(scope)`. Before the post-reconnect work:
  `ensureActive(); if (isClosed) break`.
- A `CancellationException` out of a non-suspending callback in the job (the policy,
  `onSignalConnected`) is a failure, never the job's own cancellation.
  `completeReconnect()` wraps the suspending `onPostReconnect`: the job's own
  cancellation passes (`ensureActive()`), anything else is reported and the
  connection kept.
- The full-reconnect drain passes `cancelFirst = true`, which records the jobs it
  cancels (`cancelledByFullReconnect`): their failures must not end the session the
  reconnect recovers.
- A closing session's ICE transitions are ignored (`primaryConnectionStateListener`
  returns once `isClosed`); Room's `onEngineConnected`/`Reconnected`/`Reconnecting`
  and `onFullReconnecting` return when the room is DISCONNECTED.
- `RoomEvent.Reconnected` is posted when the primary transport connects, before the
  republish runs: apps cannot time a teardown around it, so a close at any point of
  a reconnect must be safe.
- Network monitoring uses `NetworkCallbackManager` — never register a
  `ConnectivityManager.NetworkCallback` directly; Android has a 100-request hard
  limit and pre-8.0 leaks make double-registration dangerous.

## 5. Track publication lifecycle

Publish (`LocalParticipant.publishTrackImpl`): permission check → transceiver
added with `SEND_ONLY` + encodings (`engine.createSenderTransceiver`) →
renegotiation fires automatically → `engine.addTrack` suspends until the server's
`onLocalTrackPublished` (20 s deadline) → `LocalTrackPublication` created.
Simulcast uses rid-based encodings; SVC codecs (AV1/VP9) force dynacast, use
`scalabilityMode` (screenshare is always `L1T3`), and register bitrate info for
SDP munging.

Publish gates (`publishAudioTrack`, `publishTrackImpl`, `negotiate()`):

- `currentCoroutineContext().ensureActive()` before any refusal: a publish cancelled
  with its reconnect or switch job must end as a CancellationException, so that
  `republishTracks` re-parks it. Returning false would drop it.
- Then refuse `!engine.isPublishable` with `PublishException("Not connected!")`. In
  `publishAudioTrack` this comes before `acquire()`, so a refused publish never starts
  the recorder, and again after it (the start can take hundreds of ms).
- `negotiate()`: `ensureActive()` → null publisher (`PublishException`, never
  `IllegalStateException`) → stale recorder hold → `createSenderTransceiver`. A
  libwebrtc exception creating or configuring the sender becomes
  `PublishException("Failed to add the sender")`.
- `RTCEngine.addTrack`: a caller already cancelled installs no resolver and sends no
  AddTrack (section 3: a queued request can reach the next session).
- The cid is `Track.rtcTrackId`, recorded when a local track gets its native track:
  `LocalAudioTrack` init, `LocalVideoTrack`'s `rtcTrack` setter and init — never in
  `Track`'s initializer, which runs before the subclass field is set. Unpublish
  (`removeTrack(rtcTrackId)`), SyncState (`publishTracksInfo`) and metrics use it.

Republish (`republishTracks`, after a full reconnect or a switch):

- `ensureActive()` per track. `republishTrackContained` reports an unexpected failure
  (`LocalTrackPublicationFailed("Republish failed")`) and parks (retained media) or
  stops the track; on any Throwable `failed + remaining` are re-parked through
  `parkForRepublish(pubs, generation)`.
- `republishes` is guarded by `republishLock` (leaf). Cleanups bump
  `republishGeneration`, so a republish unwinding after a cleanup parks nothing (its
  tracks are released unless media is retained).
- A refused enable (`setTrackEnabled`'s failure path) never stops a track parked
  unmuted for republish (`isParkedForRepublish`); muted publications are not
  republished, so those are stopped.

Unpublish/disposal rules (source of native leaks — be careful here):

- On unpublish, video transceivers must be **stopped**, not just have the track
  removed — each publish creates new transceivers (plus one per backup codec) and
  they are retained until connection close otherwise. See `unpublishTrack` and
  `RTCEngine.stopTransceivers`; also call `track.clearSimulcastCodecs()` so backup
  codec state is rebuilt on the next publish.
- Disposal order matters. `LocalVideoTrack.dispose()`: rtcTrack → capturer →
  source → closeables. `DataChannelManager.dispose()`: unregisterObserver →
  close → dispose. `PeerConnectionTransport.close()`: close the stats gate → set
  `isClosed` → dispose PC on RTC thread → cancel scope.
- Ownership: the first `rtcTrack` passed to a PeerConnection is **owned by the
  SDK**, not libwebrtc — the SDK must dispose it (see `LocalVideoTrack.restartTrack`
  comment). The SDK disposes tracks it created; app-provided tracks follow
  `stopOnUnpublish`.
- Remote tracks: `rtcTrack` belongs to the receiver, and the subscriber PC disposes it
  when it closes. `RemoteVideoTrack`/`RemoteAudioTrack.dispose()` only `stop()`;
  nothing in the SDK disposes a remote `rtcTrack` (a dispose from Java makes the
  native teardown abort later). Track settings go through `withRTCTrack` (the RTC
  thread, where the subscriber disposes): `setShouldReceive` on
  `livekit.org.webrtc.VideoTrack`, spelled in full in `RemoteTrackPublication.kt`
  where a bare `VideoTrack` is LiveKit's. Nothing is sent for a dead track, and the
  settings debounce is cancelled when the publication loses its track
  (`Debouncer.cancelPending()` never cancels work that has begun).
- Remote participants: `handleParticipantDisconnect` removes the participant from the
  map under the Room monitor before unpublishing, then `onRemovedFromRoom()` closes its
  scope (no retries, no events). `getOrCreateRemoteParticipant` refuses unless
  `isCurrentSession(expectedSessionId)` and sets `RemoteParticipant.sessionId` before
  `updateFromInfo`. The Room monitor is a leaf, never held across an RTC hop;
  non-dispatching `remoteParticipants` collectors run under it.
- Screenshare cannot be muted — disabling it unpublishes; it requires a foreground
  service.

## 6. Data channels

Created on the **publisher** PC: `_reliable` (ordered) and `_lossy` (unordered,
maxRetransmits 0); in subscriber-primary mode the server opens mirror channels on
the subscriber side. Constraints:

- Max packet size is `MAX_DATA_PACKET_SIZE` (64 KiB − 1) and must be enforced in
  SDK code — oversized sends **close the channel** and `DataChannel.send` still
  returns true, so the return value is not a usable signal.
- Reliable packets carry a sequence number and are buffered for replay after
  resume; while RECONNECTING, reliable sends are queued, not sent.
- `resendReliableMessagesForResume` checks `isClosed` per item and catches
  `channel.send` failures: unsent items stay buffered, and it returns a failure,
  never throws. `sendSyncState` reads channel id/label on the RTC thread and skips
  disposed managers.
- Chunked streaming (DataStream) waits for `waitForBufferStatusLow` between
  chunks — keep backpressure when adding send paths.
- Known gap: `DataChannel.send` (app `publishData`, metrics) runs off the RTC thread
  and is not serialized with the channel's dispose.

## 7. Audio recorder

libwebrtc's Java recorder (`WebRtcAudioRecord`) corrupts its own state when native code
has to create or start the `AudioRecord` and that fails: the next native start aborts the
process, and a later recording thread crashes the capture resampler (livekit/libwebrtc
#343, #315; unfixed in every published build). The rule that prevents it:

- **Never let libwebrtc start recording without a successful Java-side start first.**
  Everything that makes native code record goes through `audio/AudioRecorderGate.kt`:
  `LocalParticipant.publishAudioTrack` (`acquire`, which also covers `republishTrack`
  after a full reconnect or a room switch) and `LocalAudioTrack.enabled`
  (`enableGuarded`, which covers unmute). A new path that publishes or enables an audio
  track must reach one of those two; do not call `rtcTrack.setEnabled(true)` on a local
  audio track directly.
- A refused microphone is a normal outcome, not an error to hide: return false and report
  `TrackException.MicrophoneUnavailableException`.
- Holds: `acquire(owner, options)` (internal) returns `Result<Hold>`, one hold per
  publish, bound to the transport generation read before the start;
  `onTransportClosed()` and `shutdown()` bump the generation and drop every hold.
  `Hold.isCurrent` is false once given back or once its transport closed: a stale hold
  is refused after `acquire` and again before the AddTrack and before `addTransceiver`.
  Give a hold back with `abandon()` for a publish that did not happen (also stops a
  recorder nothing else holds), `release()` on unpublish (stays warm unless a stop is
  pending), or `keepForTransport()` when a failed publish or an unpublish leaves its
  sender on a publisher that stays open (the hold then lasts until that transport
  closes).
- A publication carries its hold in the track's slot
  (`LocalAudioTrack.replaceRecorderHold`): stored before `addTrackPublication`, taken by
  `unpublishTrack` inside the same `updateTrackPublications` mutator as the removal,
  and only by the call that removed it. Concurrent publishes of one track never give
  back each other's hold.
- The gate's lock is never held across a hop to the RTC thread. Keep it that way; it is
  what makes the gate safe to call from any thread.
- `AudioRecorderStateDoctor` reaches two private libwebrtc fields by name (kept by
  `consumer-rules.pro`). `AudioRecorderStateDoctorTest` fails if a libwebrtc update renames
  them; fix the names, do not delete the test.
- Never call `JavaAudioDeviceModule.requestStartRecording()`: a client-kept recording
  thread crashes at the next native stop. Do not try to keep the recorder running across
  a teardown either, and never clear `nativeCalledInitRecording` from Java: native code
  has already stopped the recorder, and clearing the flag silences the microphone.
- `closeResources` calls `recorderGate.onTransportClosed()` only when the publisher was
  released; otherwise the recorder keeps running (native code may still record for its
  senders) and the next teardown retries. `Room.release()` → `releaseResources()`:
  `recorderGate.shutdown()` before `closeableManager.close()`, both skipped (ERROR
  logged) while `engine.hasLiveTransport`.

## 8. Session teardown

On top of the disposal order in section 5, these hold for every teardown path
(`closeSession`, `switchSession`, full reconnect, Room teardown):

- Before a peer connection is disposed: in-flight engine jobs are drained
  (`drainInFlightJobs`, the reconnect job included), the publisher's pending offer is
  drained (`drainPendingOffer`), and in-flight stats requests are drained (`drainStats`).
  Route any new stats call through `PeerConnectionTransport.requestStats` so it is counted.
- `debounce` never cancels work that has begun. An offer cancelled after it started is
  applied locally but never sent.
- `SignalClient.connect` creates the socket before registering the cancel handler, and a
  caller that is already cancelled opens no socket and closes none.

### Engine (`RTCEngine`)

- `sessionLifecycleLock` is a `ReentrantLock`: take it through `withSessionLifecycle {}`
  or `lockSessionLifecycle(self)`, never `synchronized` on it. It serializes
  `closeSession` with itself, with session starts (`join`, `switchSession`) and with a
  full reconnect's last teardown steps.
- `close(reason, sendLeave)` = `closeSession(…) != null`.
  `closeSession(reason, sendLeave, expectedSessionJob): ClosedSession?`, in order: hold
  back a pending interrupt → lock (the reconnect job: `tryLock`, backing off once
  `isClosed`) → return
  null if `isClosed`, if the job is a leftover of an earlier session
  (`isSessionCoroutine`), or if `expectedSessionJob` is not the open session's →
  `isClosed = true` → `ClosedSession(ownerSessionId)` → Leave if `sendLeave` →
  `endSignalSession()` + `abortPendingPublishTracks()` (before anything unwinds, so an
  unwinding publish's rollback leaves the doomed publisher alone) → cancel the reconnect
  job → close the scope → drain (≤1 s) the scope's coroutines and the reconnect job,
  except the caller → `listener.onTransportClosing()` → `clearSessionFields()` →
  `closeResources` → `connectionState = DISCONNECTED` → reset reliable state. The steps
  that can fail run in `teardownStep` (reported as `"RTCEngine.teardown"`, never
  rethrown); once this call flipped `isClosed` it returns its `ClosedSession` whatever
  failed (only an `Error` escapes).
- Closing is exclusive: only the call that got the `ClosedSession` reports
  `onEngineDisconnected`, and never under the session lock (the report takes
  `Room.stateLock`). `closeSession` returns, then the caller reports
  `closed.ownerSessionId`, contained (`"RTCEngine.onLeave"`, `"RTCEngine.giveUp"`).
- The reconnect job's give-up, `giveUpReconnecting(job)`, sets `selfClosingJob`
  (ThreadLocal) around the close and the report, so the nested
  `Room.handleDisconnect → engine.close()` on its stack also leaves it out of the drain.
  It never closes a session it does not belong to.
- `closeResources(reason, owner)` keeps its order (drain offer → drain stats → RTC block:
  listeners, data channels, publisher, subscriber → recorder → `client.close()`). The
  last two run even when the RTC block fails (`releaseRecorderAndSignalClient`); the
  failure is rethrown after them, so a join, switch or full reconnect never builds next
  to a live transport.
- `switchSession`: `isClosed = true` and the owner under the lock;
  `endSignalSession()` + `abortPendingPublishTracks()` before joining the reconnect job;
  the scope swap under the lock. `join`: scope swap and owner under the lock; a join that
  fails or is cancelled before the session opens releases its own signal client
  (`abortUnopenedSession(joinScope)`), unless a newer session began meanwhile.
- The session scope (`newSessionScope()`) is a `closeableSdkCoroutineScope("RTCEngine")`
  whose failure callback, `onSessionCoroutineFailed`, only launches on `failureScope`: it
  runs before the failed coroutine completes, so never block, lock, join or close in a
  handler. The failure coroutine joins the failed job, ignores jobs a
  full-reconnect drain cancelled, then `endFailedSession`: under the lock
  `closeSession("Internal error", sendLeave = true, expectedSessionJob = sessionJob)` (a
  failure of an ended session closes nothing), then reports `UNKNOWN_REASON` with the
  owner outside the lock, also when an `Error` stopped the teardown (rethrown after).
- `close()`/`closeSession()` never run on the RTC thread.

### Room

- Lock order, outer → inner: `switchMutex` → `stateLock` (kotlinx `Mutex`,
  non-reentrant) → `sessionLifecycleLock` → the RTC thread → `configurationLock` (on the
  RTC thread only). Leaves, which take no other SDK lock and never hop to the RTC
  thread: the gate lock, `metricsLock`, the Room monitor (participant map),
  `republishLock`, `reliableStateLock`, the `Teardown` monitor, `Debouncer.lock`.
- Never join the current session's connect or switch attempt under `stateLock`: a
  caller resumed inline from the attempt's completion may need `stateLock` to unwind.
  The previous-scope join in `connect()` (bounded, 1 s) runs only while DISCONNECTED.
  Code that can unwind inside an engine close (publishes resumed by
  `abortPendingPublishTracks`, the cancelled reconnect job) must not take `stateLock`.
- `handleDisconnect` (targeted by `targetSessionId`, with `endedByEngine` and
  `sendLeave`) never throws. It returns at once on a thread inside an engine close
  (`engine.holdsSessionLifecycleLock`: that close reports), waits in
  `awaitTeardown(target)` when the room is DISCONNECTED or tearing down or the target is
  stale, and otherwise tears down in `runBlocking`, a pending interrupt held back.
- `cancelAndJoinInFlight` (outside `stateLock`): cancel and join the target's switch
  attempt; stop if the target went stale; wait (bounded) for `switchMutex`, so a
  replaced switch finishes its transport teardown; cancel the connect attempt with the
  `ConnectAbortedException(reason, endedByEngine)` marker. `tearDownIfCurrent` (under
  `stateLock`) retries, at most 3 rounds, while an attempt of the target still runs.
- `tearDownLocked`: publish the `Teardown` latch (`activeTeardown`) before
  `DISCONNECTED`; each step in `runContained` (`"Room.teardown"`); `state = DISCONNECTED`
  before the remote-participant cleanup; engine close before local track cleanup, so
  cleanup never mutates a live publisher; `restoreDisconnectedState()` after the close
  (an engine callback may have raced the write); `finish()` the latch, and run a
  deferred release, before posting `Disconnected`.
- `awaitTeardown` never waits on the teardown's own thread, the RTC thread, Main
  (`isMainThread` seam) or inside an engine close, and gives up after
  `teardownWaitTimeout` (10 s). A `release()` that cannot wait defers
  `releaseResources()` (`Teardown.runWhenDone`), which runs once.
- Logging on teardown and release paths goes through `logQuietly` or
  `reportContainedFailure`: a throwing app logger must not skip a step.

### Sessions

- `Room.sessionId` is bumped under `stateLock` before `CONNECTING`/`SWITCHING`. The
  engine gets it as `ownerSessionId` (`join`, `switchSession`) and reports it with
  `onEngineDisconnected`; the Room teardown for a report targets that session, so a
  late report of an ended session does nothing. `RoomEvent.sessionId` and
  `RemoteParticipant.sessionId` carry it to apps.
- `connect()`/`switchRoom()` create their attempt lazily, publish it
  (`SessionJob(job, sessionId)`) before `CONNECTING`/`SWITCHING`, and start it after the
  lock. `connect()` rolls back before it throws (`rollBackConnect`: `NonCancellable` +
  IO, cancel and join the attempt, targeted `handleDisconnect`, bounded
  `stateLock.withLock {}`).
- Callbacks that create session state (`onJoinResponse`, `onUpdateParticipants`)
  capture the session at entry and write only while `isCurrentSession(id)`.

### Metrics and stats

- `Listener.onTransportClosing()` stops the transport's other users: called by
  `closeSession` after its drain (a `teardownStep`) and first in the full-reconnect
  `try`, not by `switchSession` (Room stops metrics before switching). Room's
  implementation takes only `metricsLock`, joins only the metrics job (≤1 s), never
  takes `stateLock` and never awaits a teardown. A new SDK user of the transport stops
  there.
- `startMetricsCollection()` is idempotent and refuses while `engine.isClosed` (under
  `metricsLock`); `onPostReconnect(true)` restarts it before `republishTracks()`. The
  loop ends on `!enableMetrics` or `isClosed`, re-checks `isClosed` after its stats
  await, and reports a failed interval (`"RTCMetrics.collect"`) and goes on.
- `StatsRequestGate` keeps the closed flag and the in-flight count in one atomic state:
  a request is either counted before the close, and waited for, or refused with an
  empty report. `drainStats` closes it and waits ≤1 s; `PeerConnectionTransport.close()`
  closes it too; any failure to issue a request releases its slot.

### Failures

- Every SDK scope comes from `sdkCoroutineScope`/`closeableSdkCoroutineScope`
  (`coroutines/SdkCoroutineExceptionHandler.kt`): a SupervisorJob and a handler that
  reports under the scope name, logs at ERROR ("Unhandled exception in SDK coroutine …")
  and forwards `OutOfMemoryError` to the thread's handler. It covers root coroutines
  only; `async` keeps its failure for `await()`; a failed root is not restarted.
- Only the engine's session scope ends the session on a failure. Everywhere else a
  failure is logged and the call goes on, so long-lived loops contain failures per item:
  `catch (e: CancellationException) { currentCoroutineContext().ensureActive(); report }`
  then `catch (e: Exception) { report }`.
- Every containment site reports through `reportContainedFailure(site, e) { message }`
  (ERROR, never throws): `SignalClient.responses`/`.requests`, `RTCThread`,
  `RTCEngine.onLeave`/`.teardown`/`.reconnectPolicy`/`.resume`/`.postReconnect`/
  `.giveUp`/`.failure`, `Room.teardown`, `LocalParticipant.republish`/`.backupCodec`,
  `RTCMetrics.collect`, `FastMatchSession.events`. Routine, expected drops (stats for a
  gone sender, an AddTrack aborted with its session) stay log-only.

## 9. Review checklist for WebRTC changes

Before finishing any change in room/, webrtc/, or track code, verify:

1. Every new PeerConnection-family call goes through an RTC-thread helper with an
   injected token, with double-checked closed/disposed state; no `id()`/`kind()` off the
   RTC thread on a published or remote track (section 1).
2. No transceiver/sender/receiver is cached across calls.
3. Nulls from blocking helpers have explicit fallbacks.
4. Disposal added/changed? Confirm ordering and that native resources
   (transceivers, sources, capturers) are released — this codebase has had real
   leaks here. Nothing disposes a remote `rtcTrack`.
5. No manual negotiate after adding publisher tracks.
6. Reconnect paths keep working for both resume and full reconnect, including a close
   at any point of either (run `livekit-android-test` — `MockE2ETest`-based tests cover
   these flows).
7. Does it publish or enable a local audio track? It must go through the recorder gate,
   and every hold must be carried or given back (section 7).
8. Does it check whether the session is closing? `isClosed`/`isPublishable` only, with
   `ensureActive()` before any refusal (sections 1 and 5).
9. Does it dispose a peer connection, add a stats call or another user of the
   transport, or touch a teardown, `stateLock` or the session lock? Check section 8.
10. New scope, long-lived loop or catch? Scopes from `sdkCoroutineScope`/
    `closeableSdkCoroutineScope`; per-item containment; contained failures through
    `reportContainedFailure`; `catch (e: Exception) { e.rethrowIfCancellationSignal() }`
    around suspending code; never `catch (e: IllegalStateException)` around anything
    that can suspend (`CancellationException` is one); no `runCatching` around suspend
    calls; a `CancellationException` out of a non-suspending call is a failure, not a
    cancellation.
11. Follow AGENTS.md error rules: no unchecked exceptions to consumers (refuse with
    false or a `PublishException`, prefer `Result`), `withDeadline` not `withTimeout`,
    `LKLog` for logging. detekt: separate `catch` clauses instead of `is` checks on the
    caught exception (`InstanceOfCheckForException`); a changed baselined signature gets
    its ID edited in the release baseline, never a regenerated baseline.

### Tests

- `BaseTest` installs `UncaughtExceptionRule` (outermost; records through the default
  uncaught handler) and `SdkCoroutineFailureRule` (`sdkFailures`; listens on
  `UnhandledCoroutineExceptions`). A test fails on any uncaught exception and on any
  contained SDK failure it did not declare: `sdkFailures.expect("RTCEngine.teardown")`
  by scope name or site, `uncaughtRule.expect(Type::class)`, both exact (`count`).
  Never weaken the rules.
- Tests run on JUnit's "Time-limited test" thread (the `Timeout` rule), not Main:
  `disconnect()`/`release()` there do wait (bounded) for a teardown on another thread.
  Keep a teardown and its waiter on helper threads, test the Main exemption through
  `isMainThread`, and join helper threads before the body ends.
- The unconfined test dispatcher and the direct RTC executor run cancellation and
  resumption inline: a publish aborted by `close()` resumes on the closing thread. To
  keep `close()` waiting for the reconnect job, block the job's thread
  (`FakeAudioRecordPrewarmer.onPrewarm`, `MockPeerConnection.onTransceiverAdded`), do
  not just suspend it. A coroutine suspended in a teardown's `runBlocking` is not on the
  thread's stack.
- The mock server answers every client LEAVE with a server LEAVE inline
  (`wsFactory.registerSignalRequestHandler { it.hasLeave() }` swallows it), and
  `MockWebSocket.close` calls `onClosed` synchronously, so `closeResources` re-enters
  `RTCEngine.onClose → reconnect()`: never block a reconnect job inside `reconnect()`
  while the test thread can reach `close()`.
- Inject engine failures by throwing from
  `sessionScopeForTest().launch(start = UNDISPATCHED)`, in the test body or on a helper
  thread, never from inside SDK work. kotlinx
  debug mode copies exceptions across resumptions and renames threads
  (`name @coroutine#N`): compare through the cause chain, and thread names with
  `startsWith`.
- Model disposed native tracks with `strictDisposal = true` mocks, and deliver remote
  tracks with `addRemoteTrack` (the subscriber's dispose disposes them). Metrics tests
  use `advanceTimeBy` + `runCurrent` only and stop every loop before the body ends.
- Crash regressions, keep them:
  `RepublishTeardownMockE2ETest.closeWhileRepublishStartsTheRecorderEndsAsCancellation`
  (the reconnect republish crash; needs the real Dagger gate) and
  `RTCMetricsMockE2ETest.publisherMetricsSurviveADisposedPublishedTrack` (the metrics
  crash).
