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

package io.livekit.android.test

import android.Manifest
import android.app.Application
import io.livekit.android.room.ReconnectType
import io.livekit.android.room.Room
import io.livekit.android.room.track.Track
import io.livekit.android.test.mock.MockPeerConnection
import io.livekit.android.test.mock.MockVideoStreamTrack
import io.livekit.android.test.mock.TestData
import io.livekit.android.test.mock.room.track.createMockLocalAudioTrack
import io.livekit.android.test.util.addTrackMonitorForTest
import io.livekit.android.test.util.awaitBounded
import io.livekit.android.test.util.isBlockedEnteringAddTrack
import io.livekit.android.test.util.lockForTest
import io.livekit.android.test.util.parkedRepublishesForTest
import io.livekit.android.test.util.publishLockForTest
import io.livekit.android.test.util.queuedRequestsForTest
import io.livekit.android.test.util.reconnectingJobForTest
import io.livekit.android.util.flow
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.async
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.flow.takeWhile
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runCurrent
import livekit.LivekitRtc
import livekit.org.webrtc.MediaStreamTrack
import livekit.org.webrtc.MockPeerConnectionFactory
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertSame
import org.junit.Assert.assertTrue
import org.junit.Test
import org.robolectric.Shadows
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference
import kotlin.concurrent.thread

/**
 * The [MockE2ETest] harness reaches what the tests that rely on it assume.
 */
@OptIn(ExperimentalCoroutinesApi::class)
class MockE2EHarnessTest : MockE2ETest() {

    @Test
    fun factoryReportsEveryPeerConnectionItCreates() = runTest {
        val factory = component.peerConnectionFactory() as MockPeerConnectionFactory
        val created = mutableListOf<MockPeerConnection>()
        factory.onPeerConnectionCreated = { created.add(it) }

        connect()

        assertEquals(factory.peerConnections.toList(), created)
        assertTrue(created.contains(getPublisherPeerConnection()))
        assertTrue(created.contains(getSubscriberPeerConnection()))
    }

    @Test
    fun queuedSignalRequestsAreReadable() = runTest {
        val job = coroutineRule.scope.launch { room.connect(TestData.EXAMPLE_URL, "token") }
        room::state.flow.takeWhile { it != Room.State.CONNECTING }.collect()
        val client = component.rtcEngine().client

        client.sendMuteTrack("TR_queued", true)

        assertEquals(listOf("TR_queued"), client.queuedRequestsForTest().map { it.mute.sid })
        prepareSignal()
        job.join()
        connectPeerConnection()
        assertEquals(emptyList<LivekitRtc.SignalRequest>(), client.queuedRequestsForTest())
        assertTrue(wsFactory.ws.sentSignalRequests().any { it.hasMute() && it.mute.sid == "TR_queued" })
    }

    @Test
    fun parkedRepublishesAreReadable() = runTest {
        connect()
        val track = room.localParticipant.createAudioTrack()
        assertTrue(room.localParticipant.publishAudioTrack(track))
        assertNull(room.localParticipant.parkedRepublishesForTest())

        room.localParticipant.prepareForFullReconnect()

        assertEquals(listOf(track), room.localParticipant.parkedRepublishesForTest()?.map { it.track })
    }

    @Test
    fun reconnectJobIsReadableAndTheReconnectIsAnswered() = runTest {
        room.setReconnectionType(ReconnectType.FORCE_FULL_RECONNECT)
        connect()
        val engine = component.rtcEngine()
        assertNull(engine.reconnectingJobForTest())

        disconnectPeerConnection()
        testScheduler.advanceTimeBy(1000)
        val job = engine.reconnectingJobForTest()
        assertTrue(job?.isActive == true)
        reconnectWebsocket()
        connectPeerConnection()
        testScheduler.advanceUntilIdle()

        assertTrue(job!!.isCompleted)
        assertNull(engine.reconnectingJobForTest())
        assertEquals(Room.State.CONNECTED, room.state)
    }

    @Test
    fun recorderStartsInsideTheGateLock() = runTest {
        connect()
        val gateLock = component.audioRecorderGate().lockForTest()
        val recorder = component.audioRecordPrewarmer()
        val heldDuringPrewarm = mutableListOf<Boolean>()
        recorder.onPrewarm = { heldDuringPrewarm.add(gateLock.isHeldByCurrentThread) }

        assertTrue(room.localParticipant.setMicrophoneEnabled(true))

        assertTrue(heldDuringPrewarm.isNotEmpty())
        assertTrue(heldDuringPrewarm.all { it })
        assertFalse(gateLock.isLocked)
    }

    @Test
    fun remoteTrackIsDeliveredThroughTheSubscriber() = runTest {
        connect()
        simulateMessageFromServer(TestData.PARTICIPANT_JOIN)
        val rtcTrack = MockVideoStreamTrack()

        addRemoteTrack(rtcTrack, TestData.REMOTE_PARTICIPANT.sid, TestData.REMOTE_VIDEO_TRACK.sid)
        advanceUntilIdle()

        val publication = room.remoteParticipants.values.first().videoTrackPublications.first().first
        assertSame(rtcTrack, publication.track?.rtcTrack)
        assertEquals(listOf<MediaStreamTrack>(rtcTrack), getSubscriberPeerConnection().remoteTracks.toList())
    }

    @Test
    fun holdingTheAddTrackMonitorStopsAPublishBeforeItsAddTrack() = runTest {
        connect()
        val engine = component.rtcEngine()
        val monitor = engine.addTrackMonitorForTest()
        val publishingThread = Thread.currentThread()
        val holding = CountDownLatch(1)
        val requestsWhileHeld = AtomicReference<List<LivekitRtc.SignalRequest>>()
        val holder = thread(name = "holder") {
            synchronized(monitor) {
                holding.countDown()
                awaitBounded { isBlockedEnteringAddTrack(publishingThread) }
                requestsWhileHeld.set(engine.client.queuedRequestsForTest() + wsFactory.ws.sentSignalRequests())
            }
        }
        assertTrue(holding.await(5, TimeUnit.SECONDS))

        assertTrue(room.localParticipant.publishAudioTrack(createMockLocalAudioTrack()))

        holder.join(5_000)
        assertFalse(holder.isAlive)
        assertTrue(checkNotNull(requestsWhileHeld.get()).none { it.hasAddTrack() })
    }

    @Test
    fun holdingTheMicrophonePublishLockParksAnEnable() = runTest {
        Shadows.shadowOf(context as Application).grantPermissions(Manifest.permission.RECORD_AUDIO)
        connect()
        val lock = room.localParticipant.publishLockForTest(Track.Source.MICROPHONE)
        lock.lock()
        val enabled = try {
            val enabling = async { room.localParticipant.setMicrophoneEnabled(true) }
            runCurrent()
            assertTrue("The enable did not wait for the lock.", enabling.isActive)
            assertNull(room.localParticipant.getTrackPublication(Track.Source.MICROPHONE))
            enabling
        } finally {
            lock.unlock()
        }

        assertTrue(enabled.await())
        assertNotNull(room.localParticipant.getTrackPublication(Track.Source.MICROPHONE))
    }

    @Test
    fun closeableManagerIsASingleton() {
        assertNotNull(component.closeableManager())
        assertSame(component.closeableManager(), component.closeableManager())
    }
}
