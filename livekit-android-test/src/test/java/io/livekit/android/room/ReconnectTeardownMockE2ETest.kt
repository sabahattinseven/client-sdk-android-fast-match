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
import io.livekit.android.events.ParticipantEvent
import io.livekit.android.events.RoomEvent
import io.livekit.android.room.network.ReconnectContext
import io.livekit.android.room.network.ReconnectPolicy
import io.livekit.android.room.track.LocalAudioTrack
import io.livekit.android.room.track.LocalVideoTrack
import io.livekit.android.room.track.LocalVideoTrackOptions
import io.livekit.android.room.track.Track
import io.livekit.android.room.track.VideoCaptureParameter
import io.livekit.android.test.MockE2ETest
import io.livekit.android.test.events.EventCollector
import io.livekit.android.test.mock.MockEglBase
import io.livekit.android.test.mock.MockRTCThreadToken
import io.livekit.android.test.mock.MockVideoCapturer
import io.livekit.android.test.mock.MockVideoStreamTrack
import io.livekit.android.test.mock.MockWebSocket
import io.livekit.android.test.mock.TestData
import io.livekit.android.test.mock.room.track.createMockLocalAudioTrack
import io.livekit.android.test.util.awaitBounded
import io.livekit.android.test.util.lockForTest
import io.livekit.android.test.util.parkedRepublishesForTest
import io.livekit.android.test.util.reconnectingJobForTest
import io.livekit.android.webrtc.peerconnection.overrideExecutorAndDispatcher
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.Job
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.StandardTestDispatcher
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runCurrent
import livekit.LivekitRtc
import livekit.org.webrtc.MockPeerConnectionFactory
import livekit.org.webrtc.PeerConnection
import livekit.org.webrtc.VideoSource
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertSame
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith
import org.mockito.Mockito.mock
import org.robolectric.RobolectricTestRunner
import java.util.Collections
import java.util.concurrent.AbstractExecutorService
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.locks.LockSupport
import kotlin.concurrent.thread
import kotlin.time.Duration

/**
 * An engine close racing the reconnect job: an app disconnect or a server Leave while a reconnect
 * republishes, gives up or tears its transport down. close() waits (bounded) for the job, except
 * for the job's own give-up, and a job that a close cancelled never acts on the session again.
 */
@ExperimentalCoroutinesApi
@RunWith(RobolectricTestRunner::class)
class ReconnectTeardownMockE2ETest : MockE2ETest() {

    /**
     * A full reconnect whose republish is held on the reconnect job's thread.
     */
    private class ParkedRepublish(
        val job: Job,
        val jobThread: Thread,
        val runner: Thread,
        val release: CountDownLatch,
        val track: LocalAudioTrack,
    )

    /**
     * Runs a full reconnect up to the republish of a retained microphone track, and parks the
     * republish where [installPark] arms the park it is given: the reconnect job then runs on
     * [ParkedRepublish.runner] and waits there until [ParkedRepublish.release] opens.
     */
    private suspend fun TestScope.parkFullReconnectRepublish(
        where: String,
        installPark: (park: () -> Unit) -> Unit,
    ): ParkedRepublish {
        room.keepLocalMediaOnDisconnect = true
        room.setReconnectionType(ReconnectType.FORCE_FULL_RECONNECT)
        connect()
        // The Dagger singletons, so that close() and the republish contend for the real lock.
        val track = room.localParticipant.createAudioTrack()
        assertTrue(room.localParticipant.publishAudioTrack(track))

        disconnectPeerConnection()
        testScheduler.advanceTimeBy(1000)
        reconnectWebsocket()
        // The rejoined job waits for both transports. Connect the publisher here, so that the
        // subscriber connects last and resumes the job on the runner.
        getPublisherPeerConnection().moveToIceConnectionState(PeerConnection.IceConnectionState.CONNECTED)

        val entered = CountDownLatch(1)
        val release = CountDownLatch(1)
        val jobThread = AtomicReference<Thread>()
        installPark {
            jobThread.set(Thread.currentThread())
            entered.countDown()
            release.await(10, TimeUnit.SECONDS)
        }
        // The subscriber answers the server's offer and connects, which resumes the job here. Only
        // the offer: by the time it returns, a close may have released the subscriber.
        val runner = thread(name = "reconnect-runner") { simulateMessageFromServer(TestData.OFFER) }
        assertTrue("The republish never reached $where.", entered.await(5, TimeUnit.SECONDS))
        assertSame(runner, jobThread.get())
        val job = checkNotNull(component.rtcEngine().reconnectingJobForTest())
        return ParkedRepublish(job, jobThread.get(), runner, release, track)
    }

    /**
     * [parkFullReconnectRepublish], parked in the recorder start, inside the recorder lock.
     */
    private suspend fun TestScope.parkFullReconnectInRecorderStart(): ParkedRepublish =
        parkFullReconnectRepublish("the recorder start") { park ->
            val recorder = component.audioRecordPrewarmer()
            recorder.onPrewarm = {
                recorder.onPrewarm = null
                park()
            }
        }

    /**
     * [parkFullReconnectRepublish], parked right after the republish added its sender to the new
     * publisher. The server never answers its AddTrack, which is still pending then.
     */
    private suspend fun TestScope.parkFullReconnectWithItsSenderAdded(): ParkedRepublish =
        parkFullReconnectRepublish("its sender") { park ->
            wsFactory.registerSignalRequestHandler { it.hasAddTrack() }
            val publisher = getPublisherPeerConnection()
            publisher.onTransceiverAdded = {
                publisher.onTransceiverAdded = null
                park()
            }
        }

    /**
     * Whether [thread] is parked in close()'s wait for the session's coroutines, the reconnect job
     * among them, before close() releases anything. That wait suspends inside the runBlocking that
     * close() runs itself, so close() is the innermost SDK frame on the stack, below the park.
     */
    private fun isWaitingForTheSessionCoroutines(thread: Thread): Boolean {
        val frames = thread.stackTrace
        val innermostSdkFrame = frames.indexOfFirst { it.className.startsWith("io.livekit.") }
        if (innermostSdkFrame < 0) {
            return false
        }
        val frame = frames[innermostSdkFrame]
        return frame.className == RTCEngine::class.java.name &&
            frame.methodName.startsWith("closeSession") &&
            frames.take(innermostSdkFrame).any { it.className == LockSupport::class.java.name }
    }

    private fun policy(nextRetryDelay: (ReconnectContext) -> Duration?) = object : ReconnectPolicy {
        override fun getNextRetryDelay(context: ReconnectContext): Duration? = nextRetryDelay(context)
    }

    private fun List<RoomEvent>.disconnectReasons() = filterIsInstance<RoomEvent.Disconnected>().map { it.reason }

    /**
     * Runs a full reconnect to its end on this thread: the rejoin, both transports connected, and
     * the republish of what was published.
     */
    private fun TestScope.completeFullReconnect() {
        disconnectPeerConnection()
        testScheduler.advanceTimeBy(1000)
        reconnectWebsocket()
        getPublisherPeerConnection().moveToIceConnectionState(PeerConnection.IceConnectionState.CONNECTED)
        connectPeerConnection()
        advanceUntilIdle()
    }

    private fun TestScope.completeSwitchHandshake() {
        testScheduler.advanceTimeBy(1000)
        wsFactory.listener.onOpen(wsFactory.ws, createOpenResponse(wsFactory.request))
        simulateMessageFromServer(TestData.JOIN_B)
        testScheduler.advanceTimeBy(1000)
        simulateMessageFromServer(TestData.OFFER_B)
        getSubscriberPeerConnection().moveToIceConnectionState(PeerConnection.IceConnectionState.CONNECTED)
        advanceUntilIdle()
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

    private fun parkedTracks(): List<Track>? = room.localParticipant.parkedRepublishesForTest()?.map { checkNotNull(it.track) }

    private fun publishedTracks(): Set<Track> = room.localParticipant.trackPublications.values.mapNotNull { it.track }.toSet()

    /**
     * close() waits for the reconnect job before it touches the transport, so a republish still
     * running cannot carry on into the teardown. The republish here has added its sender to the new
     * publisher and waits for the server. close() ended the signal session before it waited, so the
     * republish, as it unwinds, leaves that doomed publisher alone.
     */
    @Test
    fun closeWaitsForTheReconnectJobBeforeTearingDown() = runTest {
        val parked = parkFullReconnectWithItsSenderAdded()
        val engine = component.rtcEngine()
        val publisher = getPublisherPeerConnection()
        assertEquals("The republish has not added its sender.", 1, publisher.transceivers.size)
        val closed = AtomicReference<Boolean>()
        val closer = thread(name = "closer") { closed.set(engine.close()) }
        try {
            awaitBounded(message = "close() waiting for the reconnect job") { isWaitingForTheSessionCoroutines(closer) }
            assertNotNull("close() tore the transport down under the reconnect job", engine.publisher)
        } finally {
            parked.release.countDown()
        }
        closer.join(5_000)
        parked.runner.join(5_000)

        assertFalse(closer.isAlive)
        assertFalse(parked.runner.isAlive)
        assertEquals(true, closed.get())
        assertTrue(parked.job.isCompleted)
        // The unwinding republish left the doomed publisher alone.
        assertEquals(0, publisher.removeTrackCount.get())
        assertEquals(listOf(parked.track), room.localParticipant.parkedRepublishesForTest()?.map { it.track })
    }

    /**
     * Crash B with the real reconnect job. close() gives up waiting for the job after its bound,
     * disposes the transport and waits for the recorder lock, which the republish holds while it
     * starts the microphone. Once the start returns, the republish ends as a cancellation, without
     * reporting a failure, and its publication stays parked.
     */
    @Test
    fun closeDuringRepublishAcquireEndsAsCancellation() = runTest {
        val parked = parkFullReconnectInRecorderStart()
        val engine = component.rtcEngine()
        val recorder = component.audioRecordPrewarmer()
        val gateLock = component.audioRecorderGate().lockForTest()
        val events = EventCollector(room.localParticipant.events, coroutineRule.scope)
        val stopEntered = CountDownLatch(1)
        val releaseStop = CountDownLatch(1)
        val startedAt = System.nanoTime()
        val closer = thread(name = "closer") { engine.close() }
        try {
            awaitBounded(timeoutMs = 3_000) { engine.publisher == null }
            val waitedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt)
            assertTrue("close() tore the transport down after $waitedMs ms, without waiting for the reconnect job", waitedMs >= 900)
            recorder.onStop = {
                // close()'s stop, made under the recorder lock before it marks the engine
                // disconnected. The republish's own stop runs on the job's thread.
                if (Thread.currentThread() !== parked.jobThread) {
                    recorder.onStop = null
                    stopEntered.countDown()
                    releaseStop.await(10, TimeUnit.SECONDS)
                }
            }
        } finally {
            parked.release.countDown()
        }
        try {
            assertTrue("close() never stopped the recorder.", stopEntered.await(5, TimeUnit.SECONDS))
            awaitBounded { gateLock.hasQueuedThread(parked.jobThread) || parked.job.isCompleted }
        } finally {
            releaseStop.countDown()
        }
        closer.join(5_000)
        parked.runner.join(5_000)
        awaitBounded { parked.job.isCompleted }

        assertFalse(closer.isAlive)
        assertFalse(parked.runner.isAlive)
        assertEquals(emptyList<Throwable>(), uncaughtRule.uncaught)
        assertTrue(parked.job.isCancelled)
        // A republish that was refused, or failed and was contained, reports the track.
        val failures = events.stopCollecting()
            .filterIsInstance<ParticipantEvent.LocalTrackPublicationFailed>()
            .filter { it.track === parked.track }
        assertTrue("The republish did not end as a cancellation: ${failures.map { it.e }}", failures.isEmpty())
        assertEquals(listOf(parked.track), room.localParticipant.parkedRepublishesForTest()?.map { it.track })
    }

    /**
     * The reconnect job gives up while a close() from elsewhere is waiting for it. The job must not
     * wait for that close in turn: it leaves the outcome to it, so neither stalls.
     */
    @Test
    fun reconnectGiveUpDuringExternalCloseDoesNotStall() = runTest {
        connect()
        val engine = component.rtcEngine()
        val policyEntered = CountDownLatch(1)
        val releasePolicy = CountDownLatch(1)
        room.reconnectPolicy = policy { context ->
            if (context.retryCount == 0) {
                policyEntered.countDown()
                releasePolicy.await(10, TimeUnit.SECONDS)
            }
            null
        }
        val collector = EventCollector(room.events, coroutineRule.scope)
        // The reconnect job runs on this thread, inside reconnect(), and waits in the policy.
        val reconnecting = thread(name = "reconnect-runner") { disconnectPeerConnection() }
        val closed = AtomicReference<Boolean>()
        val closeMs = AtomicLong(-1)
        val closer = try {
            assertTrue("The reconnect job never asked the policy.", policyEntered.await(5, TimeUnit.SECONDS))
            thread(name = "closer") {
                val startedAt = System.nanoTime()
                closed.set(engine.close())
                closeMs.set(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt))
            }.also {
                // Marked closed under the session lock, which the close keeps while it waits for the job.
                awaitBounded(message = "The close beginning") { engine.isClosed }
            }
        } finally {
            releasePolicy.countDown()
        }
        closer.join(5_000)
        reconnecting.join(5_000)

        assertFalse("close() stalled", closer.isAlive)
        assertFalse("The reconnect job stalled", reconnecting.isAlive)
        assertEquals(true, closed.get())
        assertTrue("close() took ${closeMs.get()} ms", closeMs.get() in 0 until 700)
        // The direct engine close reports nothing, and the job's own close found it closed.
        assertEquals(emptyList<DisconnectReason>(), collector.stopCollecting().disconnectReasons())
    }

    /**
     * A reconnect that gives up before it ever suspended closes its own session at once, instead of
     * waiting for itself, and reports it exactly once.
     */
    @Test
    fun reconnectGiveUpClosesOnceWithoutWaitingForItself() = runTest {
        connect()
        room.reconnectPolicy = policy { null }
        val collector = EventCollector(room.events, coroutineRule.scope)
        val elapsedMs = AtomicLong(-1)
        // The job runs inline on this thread and gives up at its first attempt.
        val reconnecting = thread(name = "reconnect-runner") {
            val startedAt = System.nanoTime()
            disconnectPeerConnection()
            elapsedMs.set(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt))
        }
        reconnecting.join(5_000)

        assertFalse(reconnecting.isAlive)
        assertEquals(listOf(DisconnectReason.UNKNOWN_REASON), collector.stopCollecting().disconnectReasons())
        assertEquals(Room.State.DISCONNECTED, room.state)
        assertFalse(component.rtcEngine().close())
        // Waiting for itself, it would take the 1 s bound of close()'s wait.
        assertTrue("The give-up took ${elapsedMs.get()} ms", elapsedMs.get() in 0 until 900)
    }

    /**
     * A reconnect job of an ended session that gives up late, after a new session started, must
     * leave the new session alone.
     */
    @Test
    fun leftoverReconnectJobCannotCloseANewSession() = runTest {
        connect()
        val engine = component.rtcEngine()
        // Only the job's identity matters: a coroutine of the first session.
        val leftover = engine.sessionScopeForTest().launch { awaitCancellation() }
        room.disconnect()
        assertTrue(leftover.isCancelled)
        connect()
        val collector = EventCollector(room.events, coroutineRule.scope)

        engine.giveUpReconnecting(leftover)

        assertEquals(emptyList<DisconnectReason>(), collector.stopCollecting().disconnectReasons())
        assertEquals(Room.State.CONNECTED, room.state)
        assertTrue(engine.isPublishable)
    }

    /**
     * An app's reconnect policy that throws counts as giving up, instead of ending the app.
     */
    @Test
    fun throwingReconnectPolicyGivesUp() = runTest {
        connect()
        room.reconnectPolicy = policy { throw IllegalStateException("Reconnect policy failed") }
        sdkFailures.expect("RTCEngine.reconnectPolicy")
        val collector = EventCollector(room.events, coroutineRule.scope)

        thread(name = "reconnect-runner") { disconnectPeerConnection() }.join(5_000)

        assertEquals(listOf(DisconnectReason.UNKNOWN_REASON), collector.stopCollecting().disconnectReasons())
        assertEquals(Room.State.DISCONNECTED, room.state)
        assertEquals(emptyList<Throwable>(), uncaughtRule.uncaught)
    }

    /**
     * The policy is app code that does not suspend, so a CancellationException out of it is never the
     * reconnect job's own cancellation. It counts as giving up like any other failure, instead of
     * ending the job without closing the session or telling the room.
     */
    @Test
    fun reconnectPolicyThrowingACancellationGivesUp() = runTest {
        connect()
        room.reconnectPolicy = policy { throw CancellationException("The policy gave up.") }
        sdkFailures.expect("RTCEngine.reconnectPolicy")
        val collector = EventCollector(room.events, coroutineRule.scope)

        thread(name = "reconnect-runner") { disconnectPeerConnection() }.join(5_000)

        assertEquals(listOf(DisconnectReason.UNKNOWN_REASON), collector.stopCollecting().disconnectReasons())
        assertEquals(Room.State.DISCONNECTED, room.state)
        assertTrue(component.rtcEngine().isClosed)
    }

    /**
     * The reconnect job's give-up closes the session, then reports it. A report that fails must not
     * fail the job: the session is closed either way.
     */
    @Test
    fun failedReportOfAReconnectGiveUpIsContained() = runTest {
        connect()
        val engine = component.rtcEngine()
        val failure = IllegalStateException("Disconnect report failed")
        engine.listener = object : RTCEngine.Listener by room {
            override fun onEngineDisconnected(reason: DisconnectReason, sessionId: Long?) {
                throw failure
            }
        }
        room.reconnectPolicy = policy { null }
        sdkFailures.expect("RTCEngine.giveUp")

        thread(name = "reconnect-runner") { disconnectPeerConnection() }.join(5_000)

        assertTrue(engine.isClosed)
        assertSame(failure, sdkFailures.failures.single().second)
    }

    /**
     * A close() that begins while a full reconnect tears its old transport down cancels the job. The
     * job must stop there: going on would park the publications for a republish and start a rejoin
     * on whatever session is current by then.
     */
    @Test
    fun fullReconnectCancelledDuringItsTeardownStopsThere() = runTest {
        room.setReconnectionType(ReconnectType.FORCE_FULL_RECONNECT)
        connect()
        val engine = component.rtcEngine()
        val track = createMockLocalAudioTrack()
        assertTrue(room.localParticipant.publishAudioTrack(track))
        val subscriber = getSubscriberPeerConnection()
        val closer = AtomicReference<Thread>()
        subscriber.onDispose = {
            // On the reconnect job's thread, inside its teardown.
            subscriber.onDispose = null
            closer.set(thread(name = "closer") { engine.close() })
            awaitBounded { engine.isClosed }
        }

        disconnectPeerConnection()
        // Runs the job's first attempt, a full reconnect, on this thread.
        testScheduler.advanceTimeBy(1000)
        val closerThread = checkNotNull(closer.get()) { "The full reconnect never tore its transport down." }
        closerThread.join(5_000)

        assertFalse(closerThread.isAlive)
        assertNull(room.localParticipant.parkedRepublishesForTest())
        assertEquals(listOf(track), room.localParticipant.audioTrackPublications.map { it.second })
    }

    /**
     * A full reconnect held up after it released its peer connections outlives the close() that gives
     * up waiting for it, and the app's next call joins meanwhile. The rest of its teardown must leave
     * that call's signal connection open: the close released the old session's itself.
     *
     * Here the joined call's publisher would keep even an unchecked teardown off the recorder, so this
     * test does not check the recorder; [lateFullReconnectTeardownLeavesAPrewarmedMicrophoneAlone] does.
     */
    @Test
    fun lateFullReconnectTeardownLeavesTheNextCallAlone() = runTest {
        room.setReconnectionType(ReconnectType.FORCE_FULL_RECONNECT)
        connect()
        val engine = component.rtcEngine()
        val rtcExecutor = HookingRTCExecutor()
        overrideExecutorAndDispatcher(rtcExecutor, coroutineRule.dispatcher)
        val nextCall = AtomicReference<Thread>()
        val nextCallSocket = AtomicReference<MockWebSocket>()
        val oldSubscriber = getSubscriberPeerConnection()
        oldSubscriber.onDispose = {
            // Inside the full reconnect's RTC block, on the reconnect job's thread.
            oldSubscriber.onDispose = null
            rtcExecutor.afterCurrentCall {
                val driver = thread(name = "next-call") {
                    room.disconnect()
                    nextCallSocket.set(joinNextCall())
                }
                nextCall.set(driver)
                driver.join(10_000)
            }
        }
        disconnectPeerConnection()
        val job = checkNotNull(engine.reconnectingJobForTest())

        // Runs the job's first attempt, a full reconnect, on this thread.
        testScheduler.advanceTimeBy(1000)

        val driver = checkNotNull(nextCall.get()) { "The full reconnect never released its peer connections." }
        assertFalse(driver.isAlive)
        val socket = checkNotNull(nextCallSocket.get()) { "The next call never joined." }
        assertTrue(job.isCompleted)
        assertFalse("The late teardown closed the next call's signal connection.", socket.isClosed)
        assertEquals(Room.State.CONNECTED, room.state)
    }

    /**
     * [lateFullReconnectTeardownLeavesTheNextCallAlone], with a next call that has only prewarmed the
     * microphone when the held-up teardown goes on. No peer connection exists then, so only the check
     * that the job's session is still open keeps that teardown from stopping the recorder.
     */
    @Test
    fun lateFullReconnectTeardownLeavesAPrewarmedMicrophoneAlone() = runTest {
        room.setReconnectionType(ReconnectType.FORCE_FULL_RECONNECT)
        connect()
        val engine = component.rtcEngine()
        val recorder = component.audioRecordPrewarmer()
        val rtcExecutor = HookingRTCExecutor()
        overrideExecutorAndDispatcher(rtcExecutor, coroutineRule.dispatcher)
        val nextCall = AtomicReference<Thread>()
        val prewarmed = AtomicBoolean(false)
        val oldSubscriber = getSubscriberPeerConnection()
        oldSubscriber.onDispose = {
            // Inside the full reconnect's RTC block, on the reconnect job's thread.
            oldSubscriber.onDispose = null
            rtcExecutor.afterCurrentCall {
                val driver = thread(name = "next-call") {
                    room.disconnect()
                    prewarmed.set(room.localParticipant.createAudioTrack().prewarm())
                }
                nextCall.set(driver)
                driver.join(10_000)
            }
        }
        disconnectPeerConnection()
        val job = checkNotNull(engine.reconnectingJobForTest())

        // Runs the job's first attempt, a full reconnect, on this thread.
        testScheduler.advanceTimeBy(1000)

        val driver = checkNotNull(nextCall.get()) { "The full reconnect never released its peer connections." }
        assertFalse(driver.isAlive)
        assertTrue("The next call could not prewarm the microphone.", prewarmed.get())
        assertTrue(job.isCompleted)
        assertTrue("The late teardown stopped the next call's microphone.", recorder.isRecording)
    }

    /**
     * A full reconnect whose session a close() ended while the job was held up at the start of its
     * attempt leaves the transport's users alone: the close stopped them, and they may belong to the
     * next session by now.
     */
    @Test
    fun fullReconnectOfAnEndedSessionLeavesTheTransportUsersAlone() = runTest {
        room.setReconnectionType(ReconnectType.FORCE_FULL_RECONNECT)
        connect()
        val engine = component.rtcEngine()
        val room = room
        val transportClosingThreads = Collections.synchronizedList(mutableListOf<Thread>())
        val closer = AtomicReference<Thread>()
        engine.listener = object : RTCEngine.Listener by room {
            override fun onEngineReconnecting() {
                // On the reconnect job's thread: a close() ends the session meanwhile, and gives up
                // waiting for the job after its bound.
                closer.set(thread(name = "closer") { engine.close() }.also { it.join(5_000) })
                room.onEngineReconnecting()
            }

            override fun onTransportClosing() {
                transportClosingThreads.add(Thread.currentThread())
                room.onTransportClosing()
            }
        }
        disconnectPeerConnection()

        // Runs the job's first attempt, a full reconnect, on this thread.
        testScheduler.advanceTimeBy(1000)

        val closerThread = checkNotNull(closer.get()) { "The full reconnect never started." }
        assertFalse(closerThread.isAlive)
        assertEquals(listOf(closerThread), transportClosingThreads.toList())
    }

    /**
     * Connects the room again from this thread, which is not the test's, and turns the microphone on:
     * the app's next call. Returns that call's signal socket.
     */
    private fun joinNextCall(): MockWebSocket {
        val socketsBefore = wsFactory.createdWebSocketCount
        val connecting = CoroutineScope(Dispatchers.Unconfined).launch {
            room.connect(TestData.EXAMPLE_URL, "token")
        }
        awaitBounded { wsFactory.createdWebSocketCount > socketsBefore }
        val socket = wsFactory.ws
        wsFactory.listener.onOpen(socket, createOpenResponse(wsFactory.request))
        simulateMessageFromServer(TestData.JOIN)
        connectPeerConnection()
        awaitBounded { connecting.isCompleted }
        assertTrue(runBlocking { room.localParticipant.setMicrophoneEnabled(true) })
        return socket
    }

    /**
     * Runs RTC-thread calls inline, as the default test executor does. It can also run a hook on a
     * thread once the outermost RTC-thread call that thread is in has returned: a point in a teardown
     * that no lock or callback of the SDK marks.
     */
    private class HookingRTCExecutor : AbstractExecutorService() {
        /** How many RTC-thread calls the thread is in. */
        private val depth = ThreadLocal<Int>()

        @Volatile
        private var pending: Pair<Thread, () -> Unit>? = null

        /** Runs [hook] on this thread once the outermost RTC-thread call it is in has returned. */
        fun afterCurrentCall(hook: () -> Unit) {
            pending = Thread.currentThread() to hook
        }

        override fun execute(command: Runnable) {
            val outer = depth.get() ?: 0
            depth.set(outer + 1)
            try {
                command.run()
            } finally {
                depth.set(outer)
            }
            val hook = pending
            if (outer == 0 && hook != null && hook.first === Thread.currentThread()) {
                pending = null
                hook.second()
            }
        }

        override fun shutdown() = Unit

        override fun shutdownNow(): MutableList<Runnable> = mutableListOf()

        override fun isShutdown(): Boolean = false

        override fun isTerminated(): Boolean = false

        override fun awaitTermination(timeout: Long, unit: TimeUnit): Boolean = true
    }

    /**
     * A close() that begins while a full reconnect handles its rejoin's JoinResponse: the rejoin
     * must not reopen the session the close is taking down.
     */
    @Test
    fun rejoinDuringACloseDoesNotReopenTheSession() = runTest {
        room.setReconnectionType(ReconnectType.FORCE_FULL_RECONNECT)
        connect()
        val engine = component.rtcEngine()
        val room = room
        val closer = AtomicReference<Thread>()
        engine.listener = object : RTCEngine.Listener by room {
            override fun onJoinResponse(response: LivekitRtc.JoinResponse) {
                room.onJoinResponse(response)
                if (closer.get() == null) {
                    closer.set(thread(name = "closer") { engine.close() })
                    awaitBounded { engine.isClosed }
                }
            }
        }

        disconnectPeerConnection()
        testScheduler.advanceTimeBy(1000)
        reconnectWebsocket()
        val closerThread = checkNotNull(closer.get()) { "The rejoin never got its JoinResponse." }
        closerThread.join(5_000)

        assertFalse(closerThread.isAlive)
        assertTrue(engine.isClosed)
        assertFalse(engine.close())
    }

    /**
     * libwebrtc refusing a republished sender (here every new publisher refuses it) must neither end
     * the app nor lose the retained publication: the failure is reported, the publication stays
     * parked, and the next reconnect republishes it.
     */
    @Test
    fun republishFailureKeepsRetainedPublicationParked() = runTest {
        room.keepLocalMediaOnDisconnect = true
        room.setReconnectionType(ReconnectType.FORCE_FULL_RECONNECT)
        connect()
        val track = room.localParticipant.createAudioTrack()
        assertTrue(room.localParticipant.publishAudioTrack(track))
        val factory = component.peerConnectionFactory() as MockPeerConnectionFactory
        factory.onPeerConnectionCreated = { it.addTransceiverError = IllegalStateException("PeerConnection has been disposed.") }
        val events = EventCollector(room.localParticipant.events, coroutineRule.scope)

        completeFullReconnect()

        assertEquals(emptyList<Throwable>(), uncaughtRule.uncaught)
        assertEquals(Room.State.CONNECTED, room.state)
        assertEquals(listOf<Track>(track), parkedTracks())
        assertTrue(room.localParticipant.audioTrackPublications.isEmpty())
        val failures = events.stopCollecting().filterIsInstance<ParticipantEvent.LocalTrackPublicationFailed>()
        assertTrue(failures.any { it.track === track })

        factory.onPeerConnectionCreated = null
        completeFullReconnect()

        assertNull(parkedTracks())
        assertEquals(setOf<Track>(track), publishedTracks())
    }

    /**
     * Any other exception out of a republish (here the platform recorder failing to start) is
     * contained the same way: reported, with the retained publication parked again.
     */
    @Test
    fun unexpectedRepublishFailureIsReportedAndStaysParked() = runTest {
        room.keepLocalMediaOnDisconnect = true
        room.setReconnectionType(ReconnectType.FORCE_FULL_RECONNECT)
        connect()
        val track = room.localParticipant.createAudioTrack()
        assertTrue(room.localParticipant.publishAudioTrack(track))
        val recorder = component.audioRecordPrewarmer()
        recorder.onPrewarm = {
            recorder.onPrewarm = null
            throw IllegalStateException("Recorder start failed")
        }
        val events = EventCollector(room.localParticipant.events, coroutineRule.scope)
        sdkFailures.expect("LocalParticipant.republish")

        completeFullReconnect()

        assertEquals(emptyList<Throwable>(), uncaughtRule.uncaught)
        assertEquals(listOf<Track>(track), parkedTracks())
        val failure = events.stopCollecting().filterIsInstance<ParticipantEvent.LocalTrackPublicationFailed>().single()
        assertSame(track, failure.track)
        assertEquals("Republish failed", failure.e.message)
        assertEquals("Recorder start failed", failure.e.cause?.message)
    }

    /**
     * A room switch that begins while a reconnect republishes: the switch parks what the reconnect
     * already republished, and the cancelled reconnect parks what it had not. The new room gets both.
     */
    @Test
    fun switchDuringReconnectRepublishKeepsEveryPublication() = runTest {
        room.keepLocalMediaOnDisconnect = true
        room.setReconnectionType(ReconnectType.FORCE_FULL_RECONNECT)
        connect()
        val engine = component.rtcEngine()
        val video = createLocalVideoTrack()
        assertTrue(room.localParticipant.publishVideoTrack(video))
        val audio = room.localParticipant.createAudioTrack()
        assertTrue(room.localParticipant.publishAudioTrack(audio))
        disconnectPeerConnection()
        testScheduler.advanceTimeBy(1000)
        reconnectWebsocket()
        getPublisherPeerConnection().moveToIceConnectionState(PeerConnection.IceConnectionState.CONNECTED)

        // The republish takes the video first, then waits in the microphone start.
        val recorder = component.audioRecordPrewarmer()
        val entered = CountDownLatch(1)
        val release = CountDownLatch(1)
        recorder.onPrewarm = {
            recorder.onPrewarm = null
            entered.countDown()
            release.await(10, TimeUnit.SECONDS)
        }
        val runner = thread(name = "reconnect-runner") { simulateMessageFromServer(TestData.OFFER) }
        val switching = try {
            assertTrue("The republish never started the recorder.", entered.await(5, TimeUnit.SECONDS))
            assertEquals(setOf<Track>(video), publishedTracks())
            val switching = async(StandardTestDispatcher(testScheduler)) {
                room.switchRoom("ws://www.example2.com", "token_b")
            }
            runCurrent()
            // The switch parked the video and now waits for the reconnect job.
            assertTrue(engine.isClosed)
            switching
        } finally {
            release.countDown()
        }
        runner.join(5_000)
        assertFalse(runner.isAlive)
        assertEquals(setOf<Track>(video, audio), parkedTracks()?.toSet())

        completeSwitchHandshake()

        assertTrue(switching.await().isSuccess)
        assertEquals(setOf<Track>(video, audio), publishedTracks())
    }

    /**
     * Work after a successful reconnect that fails must not end the app: the connection is up and
     * stays up, and the reconnect ends normally.
     */
    @Test
    fun failingPostReconnectWorkKeepsTheConnection() = runTest {
        room.setReconnectionType(ReconnectType.FORCE_FULL_RECONNECT)
        connect()
        val engine = component.rtcEngine()
        val room = room
        engine.listener = object : RTCEngine.Listener by room {
            override suspend fun onPostReconnect(isFullReconnect: Boolean) {
                throw IllegalStateException("Post-reconnect work failed")
            }
        }
        sdkFailures.expect("RTCEngine.postReconnect")
        disconnectPeerConnection()
        testScheduler.advanceTimeBy(1000)
        val job = checkNotNull(engine.reconnectingJobForTest())

        reconnectWebsocket()
        connectPeerConnection()
        advanceUntilIdle()

        assertEquals(emptyList<Throwable>(), uncaughtRule.uncaught)
        assertTrue(job.isCompleted)
        assertFalse(job.isCancelled)
        assertEquals(ConnectionState.CONNECTED, engine.connectionState)
        assertEquals(Room.State.CONNECTED, room.state)
    }

    /**
     * A CancellationException out of the work after a successful reconnect, while the reconnect itself
     * was not cancelled, is a failure of that work like any other: the connection stays up and the
     * reconnect ends normally.
     */
    @Test
    fun cancellationOutOfPostReconnectWorkKeepsTheConnection() = runTest {
        room.setReconnectionType(ReconnectType.FORCE_FULL_RECONNECT)
        connect()
        val engine = component.rtcEngine()
        val room = room
        engine.listener = object : RTCEngine.Listener by room {
            override suspend fun onPostReconnect(isFullReconnect: Boolean) {
                throw CancellationException("Post-reconnect work was cancelled")
            }
        }
        sdkFailures.expect("RTCEngine.postReconnect")
        disconnectPeerConnection()
        testScheduler.advanceTimeBy(1000)
        val job = checkNotNull(engine.reconnectingJobForTest())

        reconnectWebsocket()
        connectPeerConnection()
        advanceUntilIdle()

        assertEquals(emptyList<Throwable>(), uncaughtRule.uncaught)
        assertTrue(job.isCompleted)
        assertFalse(job.isCancelled)
        assertEquals(ConnectionState.CONNECTED, engine.connectionState)
        assertEquals(Room.State.CONNECTED, room.state)
    }
}
