---
"client-sdk-android": patch
---

Fixed a cancelled join leaving a socket that joined the room as a participant nobody owned, and a failed socket's error being charged to the next connection attempt.
