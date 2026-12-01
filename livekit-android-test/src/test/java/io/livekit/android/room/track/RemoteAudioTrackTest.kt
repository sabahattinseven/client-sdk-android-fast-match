/*
 * Copyright 2026 LiveKit, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.livekit.android.room.track

import io.livekit.android.test.BaseTest
import io.livekit.android.test.mock.MockAudioStreamTrack
import io.livekit.android.test.mock.MockRTCThreadToken
import io.livekit.android.test.mock.MockRtpReceiver
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class RemoteAudioTrackTest : BaseTest() {

    /**
     * The subscriber connection owns a remote track's rtcTrack and disposes it when it closes
     * (RtpReceiver.dispose, called from native code). A second dispose throws there, which aborts
     * the process, so the app's dispose() must leave it alone.
     */
    @Test
    fun disposeLeavesTheReceiverOwnedTrackToItsConnection() {
        val rtcTrack = MockAudioStreamTrack(strictDisposal = true)
        val track = RemoteAudioTrack(
            name = "track",
            rtcTrack = rtcTrack,
            receiver = MockRtpReceiver.create(),
            rtcThreadToken = MockRTCThreadToken(),
        )

        track.dispose()

        assertFalse(rtcTrack.isDisposed)
        assertFalse("dispose() stops playback", rtcTrack.enabled)
        // The connection's own teardown still succeeds.
        rtcTrack.dispose()
        assertTrue(rtcTrack.isDisposed)
    }
}
