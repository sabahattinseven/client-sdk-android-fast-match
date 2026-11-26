---
"client-sdk-android": patch
---

Fixed a publisher offer being applied locally but never sent when a new negotiation request arrived while it was being created, which left published tracks never reaching the other side.
