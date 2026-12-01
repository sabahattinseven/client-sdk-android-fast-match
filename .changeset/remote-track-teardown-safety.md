---
"client-sdk-android": patch
---

`RemoteVideoTrack.dispose()` and `RemoteAudioTrack.dispose()` now only stop the track: the native track belongs to the subscriber connection, and disposing it from the app made the connection's own teardown abort natively later. Remote track handling no longer touches a native track that its connection has disposed: the media retry tells the kind from the wrapper type and drops a track whose connection closed, track settings are applied on the RTC thread and are not sent for unpublished or dead tracks, and a participant that has left posts no further events. `remoteParticipants` is empty after a disconnect, and no participant of an ended session is added afterwards.
