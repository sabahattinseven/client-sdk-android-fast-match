---
"client-sdk-android": patch
---

Started the audio recorder from Java before anything lets libwebrtc record, and refused the publish or unmute when the microphone cannot be opened, so a failed native recorder start can no longer crash the process on the next start (livekit/libwebrtc#343, #315). `setMicrophoneEnabled` and `publishAudioTrack` return false in that case and report `TrackException.MicrophoneUnavailableException`.
