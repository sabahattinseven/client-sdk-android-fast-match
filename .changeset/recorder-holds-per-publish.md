---
"client-sdk-android": patch
---

Gave every microphone publish its own hold on the audio recorder, bound to the connection it was taken on. Concurrent publishes of one track no longer give back each other's hold, a publish whose connection closed while the recorder was starting is refused before it adds its sender, and a refused or cancelled publish stops a recorder that nothing else holds. A publish that fails but leaves its sender on a connection that stays open keeps the recorder running until that connection closes, since native code may still record for that sender.
