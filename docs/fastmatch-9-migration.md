# 2.29.0-fastmatch.9: what changed and what an app has to do

Audience: whoever maintains an app on this fork (OreglTV, Omingle), and their agents. Read
this before bumping from `2.29.0-fastmatch.8`; everything in `docs/fastmatch-8-migration.md`
still holds. Source code compiles unchanged, but the app has to be rebuilt against this
version (item 1 under "What the app must do"). "Behaviour changes" lists what you will
notice at runtime.

## Why this release exists

OreglTV 1.9.0 shipped on fastmatch.8 and crashed twice inside the SDK.

**Crash B: `IllegalStateException: publisher is not configured yet!`**, from
`LocalParticipant.publishTrackImpl` under `Room.onPostReconnect`. A full reconnect had
succeeded and was republishing the microphone. Starting the recorder for that republish
takes hundreds of milliseconds on a low-end device, and the call ended inside that window:
the user hung up, the partner hung up (which tends to land just as our reconnect completes),
or the server sent a Leave. The close disposed the publisher without waiting for the
reconnect job, the republish found no publisher, and nothing on its path caught the
exception. The app could not prevent it: `RoomEvent.Reconnected` is posted before the
republish starts.

**Crash A: `IllegalStateException: MediaStreamTrack has been disposed.`**, from the metrics
collector (`RTCMetricsManager.getPublishVideoTrackSid`). Once a second it read the native id
of every published video track, and a stale cleanup in the app (fixed in OreglTV) had
disposed a camera track that was still published.

Both were fatal for the same reason: none of the SDK's long-lived coroutine scopes had an
exception handler, so an exception in SDK background work reached the thread's uncaught
exception handler and ended the process.

The review that followed found more of the same kind, fixed here too: a cancelled
`connect()` left the room CONNECTING, a teardown's late events could reach the next session,
`disconnect()` could return while another thread was still tearing the session down, a
failed join could leave its signal socket open, and metrics had no supported off switch.

## What the SDK does now

- A close waits (up to 1 s) for the reconnect job before it tears the transport down, and a
  publish that finds its session closing refuses to start or ends as a cancellation. Ending
  a call during a reconnect's republish is safe: the interrupted republish ends quietly and,
  with `keepLocalMediaOnDisconnect`, the camera and microphone tracks stay alive for the
  next call, as after any disconnect.
- No exception in the SDK's own background work (its coroutines and its fire-and-forget RTC
  thread tasks) reaches the thread's uncaught exception handler; an `OutOfMemoryError` still
  does. A failure in the engine's own work (offer and answer handling, publisher
  negotiation, the reconnect job) ends the session with `Disconnected(UNKNOWN_REASON)` and a
  Leave to the server. A failure anywhere else (one signal message, one track's republish,
  one metrics interval, remote track bookkeeping) drops that piece of work and the call goes
  on. Every such failure is logged at ERROR.
- Nothing reads a native track id off the RTC thread any more: local tracks record their id
  when they get their native track, and publish, unpublish, the resume's state sync and
  metrics use it.
- `disconnect()` and `release()` wait for a teardown that another thread is running, so the
  session is gone when they return.
- Every session has an id, `Room.sessionId`, carried by every `RoomEvent` and every
  `RemoteParticipant`.
- `connect()` rolls the room back before it throws.
- `RoomOptions(enableMetrics = false)` or `Room.enableMetrics = false` turns client metrics
  off.

## What the app must do

1. **Rebuild against fastmatch.9.** `RoomOptions` gained a last parameter, `enableMetrics`,
   which changes the JVM signatures of its constructor and of `copy`. Source compiles
   unchanged, but code compiled against fastmatch.8 that creates or copies a `RoomOptions`
   (a prebuilt module or library) fails at runtime with `NoSuchMethodError`. Everything else
   is binary compatible: `RoomException.ConnectException` keeps its constructors and
   `connect()` its result type.
2. **Forward LiveKit's ERROR log to Crashlytics.** What used to crash is now contained and
   logged at ERROR, and `LiveKit.loggingLevel` defaults to `OFF`, so without this those
   failures disappear. Most ERROR lines carry the exception; a failure that escaped an SDK
   coroutine reads "Unhandled exception in SDK coroutine <name>".

   ```kotlin
   LiveKit.loggingLevel = LoggingLevel.ERROR // or lower, to see more in logcat
   LiveKit.logger = object : LKLog.Logger {
       override fun log(priority: LoggingLevel, t: Throwable?, message: String) {
           LKLog.defaultLogger.log(priority, t, message) // keeps the logcat output
           if (priority >= LoggingLevel.ERROR) {
               val crashlytics = FirebaseCrashlytics.getInstance()
               crashlytics.log("LiveKit: $message")
               crashlytics.recordException(t ?: IllegalStateException("LiveKit: $message"))
           }
       }
   }
   ```

   The logger runs on SDK threads, sometimes while a teardown holds SDK locks: keep it fast,
   never block in it, and do not call into the `Room` from it.
3. **Never block the main thread on `disconnect()` or `release()`.** Both still run the
   whole teardown on the calling thread when they start it (typically 100–400 ms, seconds on
   a struggling device), and now also wait up to 10 s for a teardown that another thread is
   running. On the main thread they skip that wait (`disconnect()` returns, `release()`
   frees the shared resources once that teardown finishes), but a `disconnect()` that starts
   the teardown still runs all of it there. Call both from a worker, as OreglTV already
   does.

## What the app can drop

Going through what OreglTV changed for 1.9.0:

- **The retained `disconnect()` after a failed or cancelled `connect()`** (the workaround
  for a cancelled connect that left the room CONNECTING). `connect()` now rolls back before
  it throws, so the room is already DISCONNECTED by then. Keeping it is harmless while your
  connects are serialized, as they are in OreglTV: its `room.state != DISCONNECTED` check
  finds nothing to do.
- **Setting `room.enableMetrics = false` right after `LiveKit.create`** is no longer a
  workaround: the property is supported.
  `LiveKit.create(appContext, RoomOptions(enableMetrics = false))` does the same; either
  works.
- **Teardowns need no gating around reconnects.** OreglTV deliberately does not defer them,
  and that stays right: a disconnect, release or server Leave is now safe at every point of
  a reconnect.
- **The connect generation counter** can become a session comparison, see the next section.

## What the app must keep

- **The stale-Disconnected guards.** They stay whatever the SDK does: crash A's main route
  ran through the app's own cleanup queue, not through an SDK teardown, and events are still
  delivered asynchronously, so a `Disconnected` can reach your handler after the next
  `connect()` has started. Session ids make the guards exact. `connect()` advances
  `room.sessionId` as it starts, before the room leaves DISCONNECTED, and a teardown's
  events carry the session they ended. Compare `event.sessionId` with `room.sessionId` when
  the event arrives and again when the deferred cleanup finally runs: a mismatch means a
  newer connect has started, whether it is still connecting, connected, or has already
  failed again (the case a state check misses).
- **The JOIN_FAILURE in-flight guard.** `Disconnected(JOIN_FAILURE)` is posted only for a
  `connect()` that throws (or a `switchRoom()` that fails), before it throws, and is
  delivered asynchronously: it can arrive while that `connect()` is still in flight, or just
  after its catch has run. Keep ignoring it while the join is in flight. To cover the second
  case, read `room.sessionId` in `connect()`'s catch (it names the failed attempt until the
  next connect starts) and ignore a JOIN_FAILURE that carries it.

```kotlin
room.events.collect { event ->
    if (event !is RoomEvent.Disconnected) return@collect
    if (event.sessionId != room.sessionId) return@collect // a newer connect() has started
    if (event.reason == DisconnectReason.JOIN_FAILURE &&
        (joinInFlight || event.sessionId == failedJoinSessionId)
    ) {
        return@collect // connect()'s catch owns this outcome
    }
    scheduleCleanup(endedSessionId = event.sessionId)
}
// In the deferred cleanup, before disposing the camera track and calling release():
if (room.sessionId != endedSessionId || room.state != Room.State.DISCONNECTED) return
```

## Behaviour changes

### Connecting

- `connect()` rolls the room back before it throws: the room is DISCONNECTED, a server that
  had admitted the participant was sent a Leave, and one `RoomEvent.Disconnected` was
  posted, unless a newer `connect()` owns the room by then. Its reason:
  - `JOIN_FAILURE` when the attempt failed or the calling coroutine was cancelled.
    fastmatch.8 posted nothing for a cancelled connect and left the room CONNECTING. It is
    JOIN_FAILURE, not CLIENT_INITIATED, on purpose, so that the in-flight guard above covers
    it.
  - `CLIENT_INITIATED` when `disconnect()` or `release()` ended the attempt. `connect()`
    then throws a `CancellationException` ("Connect aborted: CLIENT_INITIATED") once the
    teardown is done.
  - The server's reason when a server Leave ended the session, `UNKNOWN_REASON` when a
    reconnect gave up or the engine failed. `connect()` then throws
    `RoomException.ConnectException` whose new `reason` says why; it used to throw a
    `CancellationException`, which callers took for their own cancellation. Do not retry
    `DUPLICATE_IDENTITY`, `PARTICIPANT_REMOVED`, `ROOM_DELETED` or `ROOM_CLOSED`. A session
    that ends while `connect()` publishes the `ConnectOptions.audio`/`video` tracks can also
    let `connect()` return first, followed by `Disconnected(reason)`: handle both.
  - Nothing for the `IllegalStateException` of a room that is not disconnected: that is
    thrown before anything starts.
- Cancelling a connecting coroutine suspends it until the rollback is done: usually well
  under a second, longer only while the attempt itself is stuck (a microphone start that
  hangs, for example). The rollback's teardown runs on an IO thread, not on the caller's.
  Cancelling a `connect()` after `RoomEvent.Connected` was posted, while its initial
  publishes still run, now disconnects the room.
- A cancellation inside the attempt that the caller did not cause surfaces as
  `ConnectException("The connection attempt was interrupted.")`.
- A join that fails or is cancelled before the session opens closes its own signal socket:
  no ghost participant is left in the server's room, and a later publish is refused at once
  instead of after 20 s.
- A `disconnect()` that was queued behind a new `connect()` cancels that attempt, instead of
  leaving a live session on a disconnected room.
- `connect()` waits at most 1 s for the previous session's coroutines (an RPC handler that
  does not stop, for example).

### Disconnecting and releasing

- `disconnect()` and `release()` wait up to 10 s for a teardown that another thread is
  running (after a server Leave, a reconnect that gave up, an engine failure, or a
  `disconnect()` elsewhere). They do not wait on the main thread, nor in app code that the
  teardown runs itself (an `AudioHandler`, or a collector of `room::state.flow` on
  `Dispatchers.Unconfined`): there `disconnect()` returns at once.
- A `release()` that cannot wait returns, and the peer connection factory, the audio module
  and the recorder are released once that teardown has finished.
- `disconnect()`, `release()` and the teardown never throw, also not when an app callback
  (an `AudioHandler.stop()`) or the app's logger fails: the failing step is logged at ERROR
  and the rest runs. An interrupt pending on the calling thread no longer aborts
  `disconnect()` and is restored afterwards.
- A teardown always leaves the room DISCONNECTED. A `Connected`, `Reconnected` or
  `Reconnecting` posted by a transport that raced the teardown can still arrive next to the
  `Disconnected`: decide on `room.state` and `sessionId`, not on the order of events.
- If libwebrtc fails to dispose a peer connection, the teardown still completes and posts
  `Disconnected`, logs an ERROR, and keeps the peer connection factory, the audio module and
  the microphone recorder (the indicator can stay on) rather than free them under a live
  connection. After `disconnect()` the next `connect()` retries; after `release()` they stay
  for the life of the process.

### Sessions and events

- `Room.sessionId` is 0 until the first `connect()`, advances each time `connect()` or
  `switchRoom()` starts a session (one that then fails too), and stays the same across
  reconnects. `RoomEvent.sessionId` is the session an event belongs to; events about a
  remote participant and its tracks carry that participant's session.
  `RemoteParticipant.sessionId` is the session the participant belongs to.
- A late server Leave or reconnect give-up of an ended session no longer ends the next
  session.
- Events are still delivered asynchronously and without replay: start collecting before
  `connect()`.

### Publishing

- A publish while the engine has no publisher returns false and reports
  `PublishException("Not connected!")` through `RoomEvent.TrackPublicationFailed`, without
  starting the microphone. That is the case during a full reconnect's rejoin, while closing,
  and while `connect()` is still joining: enable after `connect()` has returned, or use
  `ConnectOptions(audio = true, video = true)`. Before, an `IllegalStateException` could
  reach the caller, or the publish waited across the join. A track that was published before
  a full reconnect needs no retry (the reconnect republishes it, see below); publish a new
  one again after `Connected` or `Reconnected`.
- Two more refusals return false: "The connection changed while the microphone was starting"
  (new; the recorder is stopped again if nothing else holds it), and "Failed to add the
  sender" (libwebrtc refused the sender, which used to throw into the caller).
- A track that fails to republish after a full reconnect is reported
  (`TrackPublicationFailed`, "Republish failed" or "Failed to add the sender") and stays
  parked (with `keepLocalMediaOnDisconnect`) or is stopped; the reconnect goes on with the
  other tracks.
- A `setMicrophoneEnabled(true)` or `setCameraEnabled(true)` refused during a full
  reconnect's rejoin no longer stops a track that was published, unmuted, before the
  reconnect: the reconnect republishes it as it was. A muted one is stopped as before (muted
  publications are not republished).
- Do not re-enable, on `Reconnected`, the tracks that were published before the reconnect:
  it is posted before the republish runs, which restores them, and an enable that races the
  republish can still stop the track.

### Reconnecting

- A failure in the engine's own work ends the session: one `Disconnected(UNKNOWN_REASON)`
  for that session, an ERROR "Unhandled exception in SDK coroutine RTCEngine…", and a Leave
  to the server, so the partner sees the participant leave at once. Handle it like any other
  end of a call.
- A custom `ReconnectPolicy` that throws gives up reconnecting, with
  `Disconnected(UNKNOWN_REASON)`. That now includes a `CancellationException`, which used to
  leave a session that neither reconnected nor disconnected.
- A resume whose state sync with the server fails falls back to a full reconnect.

### Remote tracks and participants

- `RemoteVideoTrack.dispose()` and `RemoteAudioTrack.dispose()` only stop the track
  (renderers are detached). The native track belongs to the subscriber connection; an app's
  dispose used to arm a native abort at the next disconnect. Calling it is optional.
- After `disconnect()`, `remoteParticipants` is empty and no participant of the ended
  session reappears; anything left over is dropped at the next `connect()`. A participant
  who left posts nothing more, and a track whose connection closed before its publication
  arrived is dropped.
- A collector of `room::remoteParticipants.flow` that does not dispatch
  (`Dispatchers.Unconfined`) runs under the room's monitor: it must not block, nor call
  `disconnect()` or `release()` synchronously.

### Metrics and stats

- `RoomOptions(enableMetrics = false)` (null keeps the room's current value) and
  `Room.enableMetrics` are supported; the default stays on. While collecting, the room reads
  the flag once a second: turning it off stops collection within a second, turning it on
  takes effect at the next `connect()`, `switchRoom()` or full reconnect.
- Metric timestamps are in milliseconds (they were microseconds), batches with nothing in
  them are no longer sent, and collection stops before every teardown and pauses during a
  full reconnect.
- A stats request that libwebrtc refuses (`Room.getPublisherRTCStats`,
  `getSubscriberRTCStats`, track stats) delivers an empty report instead of throwing; one
  that races a teardown is either waited for or answered with an empty report.

### Signalling

- A signal message that cannot be handled, or a request that cannot be sent, is dropped and
  logged at ERROR, and the session goes on. Before, it crashed the app or silently stopped
  all further signal handling.

### FastMatchSession and switchRoom (neither app uses them yet)

- `FastMatchSession` ignores a `Disconnected` of an ended session; a join that the server
  ends now goes to IDLE with a `FastMatchEvent.SessionError`.
- A `switchRoom()` that fails after the new room answered tells that room the participant
  leaves; the room still gets `Disconnected(JOIN_FAILURE)`. A late Leave of the old room no
  longer aborts a switch in progress (that switch then has no region failover until the next
  `connect()`).

## How to verify on a device

Use a minified build with the logger from item 2 installed and, for these runs,
`LiveKit.loggingLevel = LoggingLevel.VERBOSE`. Two devices, A and B, in a call.

- **Hang up as a reconnect completes (crash B).** Put A in airplane mode for about 10 s,
  then take it out. A goes `Reconnecting`, logs `Attempting full reconnect.`, and B's video
  comes back on `Reconnected`. Hang up on A the moment it does. Repeat a dozen times, a
  little earlier and later each time. Expected: no crash, no
  `publisher is not configured yet!` anywhere in logcat, one `Disconnected`, and camera and
  microphone working on both sides in the next call.
- **Partner hangs up during a reconnect.** The same, but hang up on B while A is offline or
  just as A comes back, so that A's call ends from the other side during its reconnect.
  Expected on A: no crash, one `Disconnected`, and a working next call.
- **Connect that fails or is cancelled.** End a call while it is still connecting, and
  connect once with an expired token. Expected: `connect()` throws, `room.state` is already
  DISCONNECTED when it does, one `Disconnected` follows (JOIN_FAILURE, which the in-flight
  guard ignores, or CLIENT_INITIATED when the call was ended with `disconnect()`), and the
  next connect works.
- **Metrics off.** With metrics off, poll `room.getPublisherRTCStats` during an idle call
  (no chat): `messagesSent` of the `data-channel` stat labelled `_reliable` stays flat. With
  metrics on it climbs every second.
- **ERROR lines.** Run the usual matrix (skip repeatedly, background the app mid-call,
  switch networks) and watch the forwarded non-fatals. Expected: no crash, and few ERROR
  lines; each one is a failure the SDK contained, worth a report with its stack.
- The fastmatch.8 checks (the recorder doctor line, the `WebRtcAudioRecordExternal` lines
  that must never appear) still apply.

## Not in this release

- The speed phase: the single-peer-connection join and WebRTC 150 with WARP still need a
  livekit-server newer than v1.9.9, and a recorder hand-off that would let the republished
  microphone start at once is deferred with it. Keeping the recorder running across a full
  reconnect was rejected: it needs `requestStartRecording()` (which crashes, see the
  fastmatch.8 notes) or silences the microphone.
- A public hook for contained failures: forward the ERROR log instead.
- Native crashes are not exceptions, and no handler catches them. Known remaining routes: an
  app `publishData` racing a teardown (the data channel is used off the RTC thread), and
  exceptions thrown inside libwebrtc callbacks on native threads.
- A publish the app started before a full reconnect, still in flight when the reconnect
  begins, is not parked for the republish: it fails, possibly only at the 20 s publish
  timeout; publish again after `Reconnected`. A publish that passed its checks just before a
  close can still send its AddTrack after the close, and the next session may replay it to
  the server.
- A microphone start that hangs inside the platform blocks the teardown that waits for it:
  `disconnect()` callers on other threads give up after 10 s, but the teardown thread stays
  stuck, and a cancelled `connect()` stays suspended.
- Of a teardown's events, `TrackUnsubscribed` and `ParticipantDisconnected` can still be
  lost (the room's event scope is cancelled once `Disconnected` has gone out).
  `Disconnected` always arrives; do not rely on per-participant events at disconnect.
- A participant update of an ended session that stalls inside the SDK until the next session
  has begun can still add that participant to the new session. If you filter remote
  participants, compare `RemoteParticipant.sessionId` with `room.sessionId`.
- Thread starvation. A reconnect job stalled for more than a second, while the app ends the
  call and a whole new `connect()` completes, can still act on the new session: call
  `onFullReconnecting` into it (which parks the new call's tracks and drops its remote
  participants until its next reconnect), post `Reconnecting` for it, or stop its metrics. A
  full-reconnect teardown cut short this way can also leave the recorder holds of a disposed
  transport behind when `join()` replaces a still-open session, which can keep the
  microphone recorder running until the next teardown. All of this needs multi-second
  starvation of an SDK thread; none of it crashes.
