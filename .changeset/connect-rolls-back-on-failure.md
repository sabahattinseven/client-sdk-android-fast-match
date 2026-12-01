---
"client-sdk-android": minor
---

`Room.connect()` now rolls the room back before it throws: the room is `DISCONNECTED`, a server that had admitted the participant is sent a Leave, and `Disconnected` is posted with `JOIN_FAILURE` (the attempt failed or its caller was cancelled), `CLIENT_INITIATED` (`disconnect()` or `release()` was called meanwhile) or the reason the server or the engine ended the session with. A cancelled connect no longer leaves the room `CONNECTING`, and cancelling one suspends until the rollback is done. When the server or the engine ends the session while connecting, `connect()` throws `RoomException.ConnectException` with the new `reason` instead of a `CancellationException`. A join that fails or is cancelled before the session opens closes its signal connection, so no ghost participant is left behind, and a `switchRoom()` that fails after the new room answered tells that room the participant leaves.
