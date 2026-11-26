# 2.29.0-fastmatch.8: what changed and what an app has to do

Audience: whoever maintains an app on this fork (OreglTV, Omingle). Read this before
bumping from `2.29.0-fastmatch.7`. The API is source compatible; the items under "What the
app should change" are behaviour you will notice.

## Why this release exists

Three native crash clusters and a family of "connected but no media" calls were traced to
causes the SDK can prevent.

**Microphone crashes.** libwebrtc's Java recorder (`WebRtcAudioRecord`) keeps two flags
about what native code asked of it and only clears them on a native-initiated stop, which
native code skips when its own init or start failed. So:

- After one failed microphone start (another app or a phone call holds the microphone, the
  app is in the background, the audio HAL errors), the next start on the same audio module
  throws into JNI and the process aborts. Stack: a WebRTC worker thread through
  `AudioRecordJni::StartRecording`.
- After one failed recorder init (no `RECORD_AUDIO` permission yet), a later recording
  thread hands native code a zero-length buffer and the capture resampler runs off its
  buffer. Stack: `WebRtcAudioRecord$AudioRecordThread.run` → `nativeDataIsRecorded` → …
  SIGSEGV.

Both are open upstream (livekit/libwebrtc #343, #315) and present in every published
build, including 150.7871.09. With one `Room` kept for a whole matching session the audio
module lives that long too, so a stuck flag used to survive from one match into the next.

**Calls with no media.** A publisher offer that was cancelled half way was applied locally
but never sent, after which the connection waited forever for an answer; a join cancelled
at the wrong moment left a socket that joined the room as a participant nobody owned.

## What the SDK does now

- It never lets libwebrtc open the microphone on its own. Publishing or unmuting an audio
  track first starts the recorder from Java and is refused if that fails. A recorder that
  is already running cannot fail on the native side.
- It repairs the recorder's flags where they are provably stale, as a second line of
  defence. This reaches two private fields by reflection; the consumer rules that keep
  their names ship inside the AAR, so nothing is needed in the app's ProGuard file.
- `Room.release()` stops the recorder before the audio module is released.
- Teardown waits for stats requests that are still in flight, including the app's own.
- A cancelled join opens no socket; a disconnect during a connect leaves nothing behind;
  closing is exclusive, so a late teardown cannot destroy the next match's session.
- A room switch sends Leave to the old room, so the old peer sees the departure at once.

## What the app should change

1. **Check the result of enabling the microphone.** `setMicrophoneEnabled(true)` and
   `publishAudioTrack` return `false` when the microphone cannot be opened, and
   `RoomEvent.TrackPublicationFailed.e` is then a
   `TrackException.MicrophoneUnavailableException` whose `reason` is `PERMISSION_DENIED`,
   `RECORDER_UNAVAILABLE` or `RELEASED`. The call continues without local audio. Show the
   user that their microphone is off and retry the enable later (on foreground, after the
   permission is granted, on the next match). Before, the publish "succeeded" silently and
   set up the crash.
2. **Ask for `RECORD_AUDIO` before the first match.** Without it the microphone is now
   refused cleanly instead of being published dead.
3. **Call `disconnect()` and `release()` off the main thread.** Both block until the
   transport is gone, typically 100–400 ms and several seconds on a struggling device.
   `setCameraEnabled` / `setMicrophoneEnabled` no longer block their caller.
4. **Do not call `JavaAudioDeviceModule.requestStartRecording()`** to keep the microphone
   warm. On this libwebrtc it crashes at the next native stop
   (livekit/client-sdk-android #1056).
5. Remove workarounds that are no longer needed: joining your own stats poll before
   disconnecting (the SDK waits for it), and unpublishing tracks before `disconnect()`.

## How to verify on a device

Use a minified build, since the recorder repair depends on the shipped keep rules.

- `adb logcat -s WebRtcAudioRecordExternal` and the LiveKit log (set
  `LiveKit.loggingLevel` to `INFO`): `Audio recorder state doctor attached.` appears once
  per `Room`. These must never appear:
  `startRecording called twice without stopRecording`,
  `InitRecording called twice without StopRecording.`, native `InitRecording failed`,
  `StartRecording failed`.
- Start a match while another app records, or during a phone call; revoke `RECORD_AUDIO`
  and grant it again between matches; send the app to the background while a match is
  starting. Expected every time: no crash, a call without local audio,
  `MicrophoneUnavailableException` reported, and a working microphone on the next enable.
- Skip repeatedly, including while a connect is in flight. Expected: the other device
  always receives both tracks, and the server's room list shows no participant left
  behind.

## Not in this release

The faster join (one peer connection, offer sent with the join request) and WebRTC 150
with WARP are a later phase. Both need a newer livekit-server than v1.9.9.
