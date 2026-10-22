# Project instructions

@AGENTS.md

# Google official Android guidelines

This project follows Google's official Android development guidelines, provided as
skills from https://github.com/android/skills. They are installed locally under
`.claude/skills/` (each is a `SKILL.md` with supporting `references/`).

**Before making Android-related modifications, load the relevant skill(s) below and
follow their guidance.** They take precedence over general knowledge for their domain,
but project-specific conventions in AGENTS.md (error handling, threading, style) still
apply on top.

# WebRTC contracts (project skill)

`livekit-webrtc` is a project-authored skill distilled from this codebase (not from
the Google repo). **Load it before modifying or reviewing anything under
`io.livekit.android.room`, `io.livekit.android.webrtc`, or track/participant code.**
It covers the RTC threading contract, publisher/subscriber peer connection roles,
signaling, reconnect/ICE restart, track publication/disposal lifecycle, and data
channel constraints — rules that are enforced by convention only and fail at runtime
if violated.

Most relevant Google skills for this repository (LiveKit Android SDK):

| Skill | Use when working on |
|---|---|
| `camerax` | Camera capture, the `livekit-android-camerax` module |
| `testing-setup` | Test infrastructure, new test harnesses (`livekit-android-test`) |
| `agp-9-upgrade` | Android Gradle Plugin / build script upgrades |
| `r8-analyzer` | R8/ProGuard, consumer rules, shrinking issues |
| `android-intent-security` | Intents, exported components, deep links |
| `edge-to-edge` | System bars / insets in sample apps |
| `adaptive`, `styles`, `navigation-3` | Compose UI in `sample-app-compose` and examples |
| `migrate-xml-views-to-jetpack-compose` | Converting XML view code to Compose |
| `perfetto-trace-analysis`, `perfetto-sql` | Performance tracing and analysis |
| `android-cli` | Driving builds/devices via the Android CLI |

Also installed (use if the task calls for it): `appfunctions`, `verified-email`,
`engage-sdk-integration`, `play-billing-library-version-upgrade`, `play-policy-insights`,
`wear-compose-m3`, `display-glasses-with-jetpack-compose-glimmer`.
