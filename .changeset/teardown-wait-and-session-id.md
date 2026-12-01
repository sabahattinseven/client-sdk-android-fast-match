---
"client-sdk-android": minor
---

Added `Room.sessionId`, `RoomEvent.sessionId` and `RemoteParticipant.sessionId`, so that an app can tell an event of an ended session, which can be delivered after the next `connect()` has started, from one of the current session. `disconnect()` and `release()` now wait, up to 10 s and never on the main thread, for a teardown that another thread is running, and `release()` frees the peer connection factory and the audio module only once the peer connections are gone, deferring that when it cannot wait. Teardowns target their own session, so a late server Leave or reconnect give-up of an ended session no longer ends the next one, and a `disconnect()` queued behind a new `connect()` cancels that attempt instead of leaving a live session on a disconnected room. Every teardown step is contained, a teardown always ends `DISCONNECTED`, and `Disconnected` is always posted.
