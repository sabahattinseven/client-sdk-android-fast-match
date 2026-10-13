---
"client-sdk-android": patch
---

Wait for an in-flight publisher offer before disposing the peer connections on disconnect, room switch, and full reconnect. Publisher offers are created in the transport's own scope (via the 20 ms negotiation debounce), which the engine's teardown drain did not cover, and their RTC-thread block releases the RTC thread while awaiting each native callback — so teardown could dispose the publisher underneath a pending `createOffer`/`setLocalDescription`. Unpublishing tracks right before `disconnect()` triggers exactly this renegotiation. Teardown now drops a not-yet-started debounced offer and waits (bounded, 1 s) for one already in flight.
