---
name: livekit-webrtc
description: WebRTC contracts specific to the LiveKit Android SDK codebase - RTC
  threading rules, publisher/subscriber peer connection roles, signaling flow,
  reconnect/ICE-restart behavior, track publication/disposal lifecycle, and data
  channel constraints. Use before modifying anything under io.livekit.android.room,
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

- `executeOnRTCThread(token) { }` — fire-and-forget.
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
- Every WebSocket callback discards frames from a stale socket
  (`webSocket != currentWs`). Preserve this check in any new handler.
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
  before resending; `DataChannel.send` drains it.
- **Full**: any retry after the first, or when the server's LeaveRequest says
  RECONNECT. Tears down both peer connections (`closeResources`, fixed order:
  listeners → publisher → subscriber → data channels → signal client), rejoins,
  and `republishTracks()`.
- Backoff comes from `ReconnectPolicy` (room/network/DefaultReconnectPolicy.kt);
  hard caps: 30 retries, 60 s total, 20 s ICE-connect wait. Region failover kicks
  in from retry 1.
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

Unpublish/disposal rules (source of native leaks — be careful here):

- On unpublish, video transceivers must be **stopped**, not just have the track
  removed — each publish creates new transceivers (plus one per backup codec) and
  they are retained until connection close otherwise. See `unpublishTrack` and
  `RTCEngine.stopTransceivers`; also call `track.clearSimulcastCodecs()` so backup
  codec state is rebuilt on the next publish.
- Disposal order matters. `LocalVideoTrack.dispose()`: rtcTrack → capturer →
  source → closeables. `DataChannelManager.dispose()`: unregisterObserver →
  close → dispose. `PeerConnectionTransport.close()`: set `isClosed` → dispose PC
  on RTC thread → cancel scope.
- Ownership: the first `rtcTrack` passed to a PeerConnection is **owned by the
  SDK**, not libwebrtc — the SDK must dispose it (see `LocalVideoTrack.restartTrack`
  comment). The SDK disposes tracks it created; app-provided tracks follow
  `stopOnUnpublish`.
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
- Chunked streaming (DataStream) waits for `waitForBufferStatusLow` between
  chunks — keep backpressure when adding send paths.

## 7. Review checklist for WebRTC changes

Before finishing any change in room/, webrtc/, or track code, verify:

1. Every new PeerConnection-family call goes through an RTC-thread helper with an
   injected token, with double-checked closed/disposed state.
2. No transceiver/sender/receiver is cached across calls.
3. Nulls from blocking helpers have explicit fallbacks.
4. Disposal added/changed? Confirm ordering and that native resources
   (transceivers, sources, capturers) are released — this codebase has had real
   leaks here.
5. No manual negotiate after adding publisher tracks.
6. Reconnect paths keep working for both resume and full reconnect (run
   `livekit-android-test` — `MockE2ETest`-based tests cover these flows).
7. Follow AGENTS.md error rules: no unchecked exceptions to consumers, prefer
   `Result`, `withDeadline` not `withTimeout`, `LKLog` for logging.
