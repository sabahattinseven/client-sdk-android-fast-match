---
"client-sdk-android": patch
---

Skip attaching a remote media track that its publication already holds, so the same track no longer yields a second `RemoteTrack` and a duplicate `TrackSubscribed` event.
