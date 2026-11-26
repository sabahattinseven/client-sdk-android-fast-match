---
"client-sdk-android": patch
---

Close the publisher peer connection when creating the subscriber peer connection fails during join, instead of leaving it open until a later teardown.
