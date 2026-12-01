---
"client-sdk-android": minor
---

Fixed client metrics crashing the app (`IllegalStateException: MediaStreamTrack has been disposed.`) when a published track had been disposed: local tracks now record their id when they get their native track, and metrics, the resume's state sync, publish and unpublish use it instead of calling into libwebrtc. Metrics can be turned off with the new `RoomOptions.enableMetrics` or the now supported `Room.enableMetrics`, which the collector reads once a second. Metric timestamps are sent in milliseconds (they were microseconds), batches with no series are no longer sent, a failed interval is skipped instead of ending collection, and collection stops before every teardown and pauses while a full reconnect replaces the connection. Stats requests are counted atomically against the teardown's drain, and one that libwebrtc refuses delivers an empty report instead of throwing.
