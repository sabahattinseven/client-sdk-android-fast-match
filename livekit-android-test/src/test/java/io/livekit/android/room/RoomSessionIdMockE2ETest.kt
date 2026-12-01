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

package io.livekit.android.room

import io.livekit.android.events.DisconnectReason
import io.livekit.android.events.RoomEvent
import io.livekit.android.room.participant.Participant
import io.livekit.android.test.MockE2ETest
import io.livekit.android.test.events.EventCollector
import io.livekit.android.test.mock.MockAudioStreamTrack
import io.livekit.android.test.mock.TestData
import io.livekit.android.util.flow
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.async
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.flow.takeWhile
import kotlinx.coroutines.launch
import livekit.org.webrtc.AudioTrack
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import java.io.IOException
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import kotlin.concurrent.thread

/**
 * Room.sessionId, RoomEvent.sessionId and RemoteParticipant.sessionId, and the engine reports and
 * signal callbacks that are targeted with them: whatever arrives late from an ended session leaves
 * the next one alone.
 */
@ExperimentalCoroutinesApi
@RunWith(RobolectricTestRunner::class)
class RoomSessionIdMockE2ETest : MockE2ETest() {

    private suspend fun awaitConnecting() {
        room::state.flow
            .takeWhile { it != Room.State.CONNECTING }
            .collect()
    }

    private fun answerJoin() {
        wsFactory.listener.onOpen(wsFactory.ws, createOpenResponse(wsFactory.request))
        simulateMessageFromServer(TestData.JOIN)
        connectPeerConnection()
    }

    @Test
    fun sessionIdAdvancesWithEachConnect() = runTest {
        assertEquals(0L, room.sessionId)

        connect()
        assertEquals(1L, room.sessionId)
        room.disconnect()
        assertEquals(1L, room.sessionId)

        // A connect that fails still had a session of its own.
        val failing = async { runCatching { room.connect(TestData.EXAMPLE_URL, "token") } }
        awaitConnecting()
        wsFactory.listener.onFailure(wsFactory.ws, IOException("mock failure"), null)
        assertTrue(failing.await().isFailure)
        assertEquals(Room.State.DISCONNECTED, room.state)
        assertEquals(2L, room.sessionId)

        connect()
        assertEquals(3L, room.sessionId)
    }

    @Test
    fun teardownEventsCarryTheSessionTheyEnded() = runTest {
        connect()
        simulateMessageFromServer(TestData.PARTICIPANT_JOIN)
        addRemoteTrack(MockAudioStreamTrack(), TestData.REMOTE_PARTICIPANT.sid, TestData.REMOTE_AUDIO_TRACK.sid)
        val first = room.sessionId
        val collector = EventCollector(room.events, coroutineRule.scope)

        room.disconnect()
        connect()
        val events = collector.stopCollecting()

        val ended = events.filter {
            it is RoomEvent.TrackUnsubscribed || it is RoomEvent.ParticipantDisconnected || it is RoomEvent.Disconnected
        }
        assertEquals(3, ended.size)
        assertTrue(ended.all { it.sessionId == first })
        assertEquals(first + 1, events.filterIsInstance<RoomEvent.Connected>().single().sessionId)
    }

    @Test
    fun staleEngineDisconnectIsIgnored() = runTest {
        connect()
        val first = room.sessionId
        room.disconnect()
        connect()
        val collector = EventCollector(room.events, coroutineRule.scope)

        room.onEngineDisconnected(DisconnectReason.SERVER_SHUTDOWN, first)

        assertEquals(Room.State.CONNECTED, room.state)
        assertTrue(collector.stopCollecting().none { it is RoomEvent.Disconnected })
    }

    /**
     * The report of an ended session arrives while the next connect waits for its join: it must not
     * abort that connect.
     */
    @Test
    fun staleEngineReportDuringANewConnectIsIgnored() = runTest {
        connect()
        val first = room.sessionId
        room.disconnect()
        val connecting = coroutineRule.scope.launch { room.connect(TestData.EXAMPLE_URL, "token") }
        awaitConnecting()

        room.onEngineDisconnected(DisconnectReason.SERVER_SHUTDOWN, first)
        assertEquals(Room.State.CONNECTING, room.state)

        answerJoin()
        connecting.join()
        assertEquals(Room.State.CONNECTED, room.state)
        assertEquals(first + 1, room.sessionId)
    }

    /**
     * The signal connection of an ended session can still deliver an update, and one that stalls until
     * the next session began must not add its participants to that session.
     */
    @Test
    fun participantUpdateOfAnEndedSessionAddsNoOneToTheNext() = runTest {
        connect()
        simulateMessageFromServer(TestData.PARTICIPANT_JOIN)
        val inUpdate = CountDownLatch(1)
        val resume = CountDownLatch(1)
        // The update below stalls in the removal of this track's participant.
        val rtcTrack = StopHookAudioTrack {
            inUpdate.countDown()
            resume.await(10, TimeUnit.SECONDS)
        }
        addRemoteTrack(rtcTrack, TestData.REMOTE_PARTICIPANT.sid, TestData.REMOTE_AUDIO_TRACK.sid)
        val update = listOf(
            TestData.PARTICIPANT_DISCONNECT.update.participantsList.single(),
            TestData.REMOTE_PARTICIPANT_B,
        )
        val staleSignal = thread(name = "old-signal") { room.onUpdateParticipants(update) }
        val connecting = try {
            assertTrue("The update never started.", inUpdate.await(5, TimeUnit.SECONDS))
            // Meanwhile the session ends, and the next one starts.
            room.disconnect()
            coroutineRule.scope.launch { room.connect(TestData.EXAMPLE_URL, "token") }.also { awaitConnecting() }
        } finally {
            resume.countDown()
        }
        staleSignal.join(5_000)
        answerJoin()
        connecting.join()

        assertFalse(staleSignal.isAlive)
        assertEquals(Room.State.CONNECTED, room.state)
        assertFalse(room.remoteParticipants.containsKey(Participant.Identity(TestData.REMOTE_PARTICIPANT_B.identity)))
        assertNull(room.getParticipantBySid(TestData.REMOTE_PARTICIPANT_B.sid))
    }

    /**
     * A join response handled after its session ended leaves the disconnected room alone.
     */
    @Test
    fun lateJoinResponseLeavesTheDisconnectedRoomAlone() = runTest {
        connect()
        room.disconnect()

        room.onJoinResponse(TestData.JOIN_B.join)

        assertNull(room.name)
        assertNull(room.sid)
        assertNull(room.metadata)
        assertTrue(room.remoteParticipants.isEmpty())
    }

    /**
     * A remote audio track whose stop ([setEnabled] false) runs [onStop] synchronously, inside the room's
     * removal of its participant.
     */
    private class StopHookAudioTrack(private val onStop: () -> Unit) : AudioTrack(1L) {
        @Volatile
        private var enabled = true

        override fun id(): String = "stop_hook_audio"
        override fun kind(): String = AUDIO_TRACK_KIND
        override fun enabled(): Boolean = enabled
        override fun setEnabled(enable: Boolean): Boolean {
            enabled = enable
            if (!enable) {
                onStop()
            }
            return true
        }

        override fun state(): State = State.LIVE
        override fun setVolume(volume: Double) {}
        override fun dispose() {}
        override fun isDisposed(): Boolean = false
    }
}
