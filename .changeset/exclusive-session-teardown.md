---
"client-sdk-android": patch
---

Made engine teardown exclusive and ordered: a late close can no longer tear down the next session, a disconnect during the initial connect leaves no session or peer connection behind, and local tracks are cleaned up only after the peer connections are disposed.
