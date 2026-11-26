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

package io.livekit.android.room.participant

import io.livekit.android.test.MockE2ETest
import io.livekit.android.test.mock.TestData
import io.livekit.android.test.mock.room.track.createMockLocalAudioTrack
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.async
import kotlinx.coroutines.test.StandardTestDispatcher
import kotlinx.coroutines.test.runCurrent
import livekit.LivekitModels
import livekit.LivekitRtc
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertTrue
import org.junit.Test

@OptIn(ExperimentalCoroutinesApi::class)
class FastPublishMockE2ETest : MockE2ETest() {
    @Test fun dualFast() = checkPublication(fast = true)

    @Test fun dualSequential() = checkPublication(fast = false)

    private fun checkPublication(fast: Boolean) = runTest {
        connect()
        runCurrent()
        room.localParticipant.setEnabledPublishCodecs(
            if (fast) listOf(LivekitModels.Codec.newBuilder().setMime("video/VP8").build()) else emptyList(),
        )
        val track = createMockLocalAudioTrack()
        var add: LivekitRtc.AddTrackRequest? = null
        var senderExistedAtRegistration: Boolean? = null
        wsFactory.registerSignalRequestHandler { request ->
            if (request.hasAddTrack()) {
                add = request.addTrack
                senderExistedAtRegistration = track.transceiver != null
                true
            } else {
                false
            }
        }
        // Queued rather than eager dispatch, so that the order observed is the order the publish
        // asks for, and not a side effect of how the unconfined test dispatcher nests coroutines.
        val publishing = async(StandardTestDispatcher(testScheduler)) {
            room.localParticipant.publishAudioTrack(track)
        }
        runCurrent()
        assertNotNull(add)
        // No sender may be created until registration has been sent.
        assertEquals(false, senderExistedAtRegistration)
        assertFalse(publishing.isCompleted)
        assertEquals(fast, track.transceiver != null)
        assertTrue(room.localParticipant.trackPublications.isEmpty())
        simulateMessageFromServer(
            LivekitRtc.SignalResponse.newBuilder().setTrackPublished(
                LivekitRtc.TrackPublishedResponse.newBuilder().setCid(requireNotNull(add).cid)
                    .setTrack(TestData.LOCAL_AUDIO_TRACK),
            ).build(),
        )
        runCurrent()
        assertTrue(publishing.await())
        assertNotNull(track.transceiver)
        assertEquals(1, room.localParticipant.trackPublications.size)
    }
}
