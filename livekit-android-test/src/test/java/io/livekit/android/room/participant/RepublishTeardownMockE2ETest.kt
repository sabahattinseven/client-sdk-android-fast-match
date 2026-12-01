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

import io.livekit.android.room.DefaultsManager
import io.livekit.android.room.track.LocalVideoTrack
import io.livekit.android.room.track.LocalVideoTrackOptions
import io.livekit.android.room.track.Track
import io.livekit.android.room.track.VideoCaptureParameter
import io.livekit.android.test.MockE2ETest
import io.livekit.android.test.mock.MockAudioStreamTrack
import io.livekit.android.test.mock.MockEglBase
import io.livekit.android.test.mock.MockRTCThreadToken
import io.livekit.android.test.mock.MockVideoCapturer
import io.livekit.android.test.mock.MockVideoStreamTrack
import io.livekit.android.test.mock.room.track.createMockLocalAudioTrack
import io.livekit.android.test.util.addTrackMonitorForTest
import io.livekit.android.test.util.awaitBounded
import io.livekit.android.test.util.isBlockedEnteringAddTrack
import io.livekit.android.test.util.lockForTest
import io.livekit.android.test.util.parkedRepublishesForTest
import io.livekit.android.test.util.queuedRequestsForTest
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import livekit.LivekitRtc
import livekit.org.webrtc.VideoSource
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith
import org.mockito.Mockito.mock
import org.robolectric.RobolectricTestRunner
import java.util.Collections
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import kotlin.concurrent.thread

/**
 * A publish racing the end of its session on another thread: an app disconnect or a server Leave
 * closing the engine while a reconnect republishes its tracks, or while an app publish runs. The
 * publish must end as a cancellation or a refusal, never with an exception that escapes to the
 * thread (which ends the app), and must send no AddTrack once its session is closing.
 */
@ExperimentalCoroutinesApi
@RunWith(RobolectricTestRunner::class)
class RepublishTeardownMockE2ETest : MockE2ETest() {

    private val uncaught: MutableList<Throwable> = Collections.synchronizedList(mutableListOf())

    /**
     * Shaped like the engine's session scope, where the reconnect job republishes: what escapes a
     * coroutine there goes to the thread's uncaught exception handler. Recorded here instead.
     */
    private fun engineLikeScope() = CoroutineScope(
        coroutineRule.dispatcher + SupervisorJob() + CoroutineExceptionHandler { _, e -> uncaught += e },
    )

    /**
     * Crash B. close() cancels the reconnect job, disposes the publisher and then waits for the
     * recorder lock, which the republish holds while it starts the microphone. Once the start
     * returns, the republish must stop as a cancellation: no AddTrack, no publish on the disposed
     * publisher, and its publication stays parked for the next session.
     */
    @Test
    fun closeWhileRepublishStartsTheRecorderEndsAsCancellation() = runTest {
        room.keepLocalMediaOnDisconnect = true
        connect()
        val engine = component.rtcEngine()
        // The Dagger singletons, so that close() and the republish contend for the real lock.
        val gate = component.audioRecorderGate()
        val recorder = component.audioRecordPrewarmer()
        val gateLock = gate.lockForTest()
        val track = room.localParticipant.createAudioTrack()
        assertTrue(room.localParticipant.publishAudioTrack(track))
        val cid = track.rtcTrack.id()
        // What a full reconnect does before it republishes.
        room.localParticipant.prepareForFullReconnect()
        gate.onTransportClosed()

        val publishingThread = Thread.currentThread()
        val republishJob = AtomicReference<Job>()
        val closer = AtomicReference<Thread>()
        var queuedWhileParked: List<LivekitRtc.SignalRequest>? = null
        recorder.onPrewarm = {
            recorder.onPrewarm = null
            // close() cancels the reconnect job before it tears the session down.
            republishJob.get().cancel()
            closer.set(thread(name = "closer") { engine.close() })
            // close() has disposed the publisher and now waits for the lock this start holds.
            awaitBounded { engine.publisher == null }
        }
        recorder.onStop = {
            // close()'s stop, made while it holds the lock and has not marked the engine
            // disconnected yet. Keep it here until the republish has decided, and read the queue
            // before close() clears it.
            if (Thread.currentThread() === closer.get()) {
                recorder.onStop = null
                awaitBounded { gateLock.hasQueuedThread(publishingThread) || republishJob.get().isCompleted }
                queuedWhileParked = engine.client.queuedRequestsForTest()
            }
        }
        val outcome = AtomicReference<Throwable>()
        val scope = engineLikeScope()
        try {
            scope.launch {
                // The launch may run before it returns: take the job from inside.
                republishJob.set(coroutineContext.job)
                try {
                    room.localParticipant.republishTracks()
                } catch (e: CancellationException) {
                    outcome.set(e)
                    throw e
                }
            }.join()
            val closerThread = checkNotNull(closer.get()) { "The republish never started the recorder." }
            closerThread.join(5_000)

            assertFalse(closerThread.isAlive)
            assertEquals(emptyList<Throwable>(), uncaught.toList())
            assertTrue("Expected a cancellation, got ${outcome.get()}", outcome.get() is CancellationException)
            assertEquals(listOf(track), room.localParticipant.parkedRepublishesForTest()?.map { it.track })
            assertTrue(queuedWhileParked!!.none { it.hasAddTrack() && it.addTrack.cid == cid })
        } finally {
            scope.cancel()
        }
    }

    /**
     * The same race without the recorder: close() runs to completion while the republish is past
     * its connection checks, about to request its AddTrack. The republish ends as a cancellation,
     * so the publication stays parked even without retained media, and it sends no AddTrack.
     */
    @Test
    fun closeAfterTheRepublishPassedItsConnectionChecksEndsAsCancellation() = runTest {
        connect()
        val engine = component.rtcEngine()
        val track = createMockLocalAudioTrack(mediaTrack = MockAudioStreamTrack(id = "republished_cid"))
        assertTrue(room.localParticipant.publishAudioTrack(track))
        room.localParticipant.prepareForFullReconnect()

        val republishJob = AtomicReference<Job>()
        // close() cancels the reconnect job before it tears the session down.
        val closer = closeWhenThePublishEntersAddTrack(Thread.currentThread()) { republishJob.get().cancel() }
        val outcome = AtomicReference<Throwable>()
        val scope = engineLikeScope()
        try {
            scope.launch {
                republishJob.set(coroutineContext.job)
                try {
                    room.localParticipant.republishTracks()
                } catch (e: CancellationException) {
                    outcome.set(e)
                    throw e
                }
            }.join()

            assertTrue(closer.awaitClosedInTheWindow())
            assertEquals(emptyList<Throwable>(), uncaught.toList())
            assertTrue(outcome.get() is CancellationException)
            assertEquals(listOf(track), room.localParticipant.parkedRepublishesForTest()?.map { it.track })
            assertTrue(engine.client.queuedRequestsForTest().none { it.hasAddTrack() && it.addTrack.cid == "republished_cid" })
        } finally {
            scope.cancel()
        }
    }

    /**
     * A publish nobody cancelled, such as an app publish, whose session closes after its connection
     * checks: it fails like any publish without a connection, by returning false.
     */
    @Test
    fun publishWhoseSessionClosesAfterItsConnectionChecksReturnsFalse() = runTest {
        connect()
        val track = createMockLocalAudioTrack(mediaTrack = MockAudioStreamTrack(id = "published_cid"))
        val closer = closeWhenThePublishEntersAddTrack(Thread.currentThread())

        val published = room.localParticipant.publishAudioTrack(track)

        assertTrue(closer.awaitClosedInTheWindow())
        assertFalse(published)
    }

    /**
     * A close() on its own thread, timed to land while a publish is past its connection checks and
     * has not requested its AddTrack yet.
     */
    private class WindowCloser(private val thread: Thread, private val closedInTheWindow: AtomicBoolean) {
        /** Waits for the close to finish. True when it ran entirely while the publish was held. */
        fun awaitClosedInTheWindow(): Boolean {
            thread.join(5_000)
            return !thread.isAlive && closedInTheWindow.get()
        }
    }

    /**
     * Holds the monitor RTCEngine.addTrack enters first, waits until the publish on
     * [publishingThread] blocks there, runs [beforeClose] and close() to completion, and only then
     * lets the publish go on.
     */
    private fun closeWhenThePublishEntersAddTrack(publishingThread: Thread, beforeClose: () -> Unit = {}): WindowCloser {
        val engine = component.rtcEngine()
        val monitor = engine.addTrackMonitorForTest()
        val holding = CountDownLatch(1)
        val closedInTheWindow = AtomicBoolean(false)
        val closer = thread(name = "closer") {
            synchronized(monitor) {
                holding.countDown()
                awaitBounded(message = "The publish entering addTrack") { isBlockedEnteringAddTrack(publishingThread) }
                beforeClose()
                engine.close()
                closedInTheWindow.set(engine.publisher == null && isBlockedEnteringAddTrack(publishingThread))
            }
        }
        assertTrue(holding.await(5, TimeUnit.SECONDS))
        return WindowCloser(closer, closedInTheWindow)
    }

    /**
     * A publish nobody cancelled whose microphone start straddles close(): close() has disposed
     * the publisher and waits for the recorder lock, but has not marked the engine disconnected
     * yet. The publish is refused before its AddTrack.
     */
    @Test
    fun publishWhileTheSessionClosesIsRefusedBeforeAddTrack() = runTest {
        connect()
        val engine = component.rtcEngine()
        val recorder = component.audioRecordPrewarmer()
        val gateLock = component.audioRecorderGate().lockForTest()
        val track = room.localParticipant.createAudioTrack()
        val cid = track.rtcTrack.id()

        val publishingThread = Thread.currentThread()
        val publishDone = AtomicBoolean(false)
        val closer = AtomicReference<Thread>()
        var queuedWhileClosing: List<LivekitRtc.SignalRequest>? = null
        recorder.onPrewarm = {
            recorder.onPrewarm = null
            closer.set(thread(name = "closer") { engine.close() })
            awaitBounded { engine.publisher == null }
        }
        recorder.onStop = {
            if (Thread.currentThread() === closer.get()) {
                recorder.onStop = null
                awaitBounded { gateLock.hasQueuedThread(publishingThread) || publishDone.get() }
                queuedWhileClosing = engine.client.queuedRequestsForTest()
            }
        }

        val published = try {
            room.localParticipant.publishAudioTrack(track)
        } finally {
            publishDone.set(true)
            closer.get()?.join(5_000)
        }

        val closerThread = checkNotNull(closer.get()) { "The publish never started the recorder." }
        assertFalse(closerThread.isAlive)
        assertFalse(published)
        val addTracks = queuedWhileClosing!! + wsFactory.ws.sentSignalRequests()
        assertTrue(addTracks.none { it.hasAddTrack() && it.addTrack.cid == cid })
    }

    private fun createLocalVideoTrack() = LocalVideoTrack(
        capturer = MockVideoCapturer(),
        source = mock(VideoSource::class.java),
        name = "",
        options = LocalVideoTrackOptions(
            isScreencast = false,
            deviceId = null,
            position = null,
            captureParams = VideoCaptureParameter(width = 1280, height = 720, maxFps = 30),
        ),
        rtcTrack = MockVideoStreamTrack(),
        peerConnectionFactory = component.peerConnectionFactory(),
        context = context,
        eglBase = MockEglBase(),
        defaultsManager = DefaultsManager(),
        trackFactory = mock(LocalVideoTrack.Factory::class.java),
        rtcThreadToken = MockRTCThreadToken(),
    )

    /**
     * Runs a republish of what is parked in an engine-like scope. The room's teardown arrives while
     * it starts the microphone: it cancels the republish, as close() cancels the reconnect job, and
     * cleans up the local participant before the republish has unwound.
     */
    private suspend fun republishOutlivingTheTeardown() {
        val recorder = component.audioRecordPrewarmer()
        val republishJob = AtomicReference<Job>()
        val cleanedUp = AtomicBoolean(false)
        recorder.onPrewarm = {
            recorder.onPrewarm = null
            republishJob.get().cancel()
            val teardown = thread(name = "teardown") { room.localParticipant.cleanup() }
            teardown.join(5_000)
            cleanedUp.set(!teardown.isAlive)
        }
        val scope = engineLikeScope()
        try {
            scope.launch {
                republishJob.set(coroutineContext.job)
                room.localParticipant.republishTracks()
            }.join()
        } finally {
            scope.cancel()
        }
        assertTrue("The cleanup never ran during the republish.", cleanedUp.get())
        assertEquals(emptyList<Throwable>(), uncaught.toList())
    }

    /**
     * A republish still unwinding when the room's teardown has released the parked publications must
     * not park them again: a stale publication would be republished into the next session in place
     * of the current one. Retained media stays as it is.
     */
    @Test
    fun lateReparkAfterCleanupIsDropped() = runTest {
        room.keepLocalMediaOnDisconnect = true
        connect()
        val track = room.localParticipant.createAudioTrack()
        assertTrue(room.localParticipant.publishAudioTrack(track))
        room.localParticipant.prepareForFullReconnect()

        republishOutlivingTheTeardown()

        assertNull(room.localParticipant.parkedRepublishesForTest())
        assertFalse((track.rtcTrack as MockAudioStreamTrack).disposed)
        assertTrue(track.enabled)
    }

    /**
     * Without retained media the teardown releases what is parked. A republish that unwinds after it
     * releases the tracks it still held instead of parking them.
     */
    @Test
    fun lateReparkAfterReleasingCleanupReleasesTheTrack() = runTest {
        connect()
        val track = room.localParticipant.createAudioTrack()
        assertTrue(room.localParticipant.publishAudioTrack(track))
        room.localParticipant.prepareForFullReconnect()

        republishOutlivingTheTeardown()

        assertNull(room.localParticipant.parkedRepublishesForTest())
        assertTrue((track.rtcTrack as MockAudioStreamTrack).disposed)
    }

    /**
     * A republish cancelled while it publishes its first track must not go on to the next one, a
     * microphone whose recorder nothing would hold. Both stay parked for the next attempt.
     */
    @Test
    fun cancelledRepublishDoesNotStartTheRecorderForTheNextTrack() = runTest {
        room.keepLocalMediaOnDisconnect = true
        connect()
        val video = createLocalVideoTrack()
        val videoCid = video.rtcTrack.id()
        assertTrue(room.localParticipant.publishVideoTrack(video))
        val audio = room.localParticipant.createAudioTrack()
        val audioCid = audio.rtcTrack.id()
        assertTrue(room.localParticipant.publishAudioTrack(audio))
        room.localParticipant.prepareForFullReconnect()
        val recorder = component.audioRecordPrewarmer()
        val prewarmsBefore = recorder.prewarmCount
        val requestsBefore = wsFactory.ws.sentSignalRequests().size
        // The video's AddTrack stays unanswered.
        wsFactory.registerSignalRequestHandler { request -> request.hasAddTrack() }
        val outcome = AtomicReference<Throwable>()
        val scope = engineLikeScope()
        try {
            val republish = scope.launch {
                try {
                    room.localParticipant.republishTracks()
                } catch (e: CancellationException) {
                    outcome.set(e)
                    throw e
                }
            }
            val sentDuringRepublish = { wsFactory.ws.sentSignalRequests().drop(requestsBefore) }
            assertTrue(
                "The video republish did not wait for its AddTrack.",
                !republish.isCompleted && sentDuringRepublish().any { it.hasAddTrack() && it.addTrack.cid == videoCid },
            )

            republish.cancel()
            republish.join()

            assertEquals(emptyList<Throwable>(), uncaught.toList())
            assertTrue("Expected a cancellation, got ${outcome.get()}", outcome.get() is CancellationException)
            assertEquals(prewarmsBefore, recorder.prewarmCount)
            assertEquals(listOf<Track>(video, audio), room.localParticipant.parkedRepublishesForTest()?.map { it.track })
            val addTracks = component.rtcEngine().client.queuedRequestsForTest() + sentDuringRepublish()
            assertTrue(addTracks.none { it.hasAddTrack() && it.addTrack.cid == audioCid })
        } finally {
            scope.cancel()
        }
    }
}
