---
"client-sdk-android": patch
---

Stopped exceptions in SDK background work from crashing the app. Every long-lived SDK coroutine scope now has an exception handler, and long-lived loops contain failures per item: a failure in the engine's own session work (offer and answer handling, publisher negotiation, the reconnect job) ends the session with `Disconnected(UNKNOWN_REASON)` and a Leave to the server; a signal message that cannot be handled, a request that cannot be sent, a failed fire-and-forget task on the RTC thread or a room event `FastMatchSession` fails to handle is dropped; and the steps of a teardown or release go on when one of them, the app's `AudioHandler` or the app's logger fails. Each contained failure is logged at ERROR, one that escaped a coroutine as "Unhandled exception in SDK coroutine <name>"; LiveKit logging is off by default, so forward ERROR to your crash reporter. An `OutOfMemoryError` still reaches the thread's uncaught exception handler.
