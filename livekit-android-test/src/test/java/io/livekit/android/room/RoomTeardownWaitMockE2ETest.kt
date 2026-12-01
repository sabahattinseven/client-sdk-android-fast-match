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

import io.livekit.android.audio.AudioRecorderGate
import io.livekit.android.events.DisconnectReason
import io.livekit.android.events.RoomEvent
import io.livekit.android.room.network.ReconnectContext
import io.livekit.android.room.network.ReconnectPolicy
import io.livekit.android.test.MockE2ETest
import io.livekit.android.test.events.EventCollector
import io.livekit.android.test.mock.TestData
import io.livekit.android.test.util.awaitBounded
import io.livekit.android.util.LKLog
import io.livekit.android.util.LoggingLevel
import io.livekit.android.util.flow
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.Job
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import livekit.LivekitRtc
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertSame
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference
import kotlin.concurrent.thread
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds

/**
 * disconnect() and release() against a teardown that is still running: they wait for it (bounded,
 * never where that could deadlock), release() never frees the shared resources under live peer
 * connections, and a teardown that queued behind a newer connection attempt cancels that attempt
 * before it tears down.
 *
 * The test thread is not the main thread, and waits are real: teardowns and waiters run on helper
 * threads, never on the test thread while it may hold what they need.
 */
@ExperimentalCoroutinesApi
@RunWith(RobolectricTestRunner::class)
class RoomTeardownWaitMockE2ETest : MockE2ETest() {

    /**
     * The server does not answer the Leave a disconnect sends, so the engine closes inside the room's
     * own teardown, after the room is already DISCONNECTED.
     */
    private fun swallowServerLeave() {
        wsFactory.registerSignalRequestHandler { it.hasLeave() }
    }

    /**
     * Blocks the next teardown once it has written DISCONNECTED, before it closes the engine: a
     * collector of the state that does not dispatch runs inline on the teardown's thread.
     */
    private fun blockTeardownAtDisconnected(entered: CountDownLatch, gate: CountDownLatch): Job {
        return coroutineRule.scope.launch(start = CoroutineStart.UNDISPATCHED) {
            room::state.flow.first { it == Room.State.DISCONNECTED }
            entered.countDown()
            gate.await(10, TimeUnit.SECONDS)
        }
    }

    /**
     * Records, when the shared resources are released, whether the session's peer connections had been
     * disposed by then.
     */
    private fun probePeerConnectionsAtRelease(): AtomicReference<Boolean> {
        val publisher = getPublisherPeerConnection()
        val subscriber = getSubscriberPeerConnection()
        val disposedAtRelease = AtomicReference<Boolean>()
        component.closeableManager().registerClosable {
            disposedAtRelease.set(publisher.isDisposed && subscriber.isDisposed)
        }
        return disposedAtRelease
    }

    private fun policy(nextRetryDelay: (ReconnectContext) -> Duration?) = object : ReconnectPolicy {
        override fun getNextRetryDelay(context: ReconnectContext): Duration? = nextRetryDelay(context)
    }

    private fun Thread.isParked() = state == Thread.State.WAITING || state == Thread.State.TIMED_WAITING

    /** Whether [thread] waits inside the engine's transport teardown, in its drains. */
    private fun isWaitingInTransportTeardown(thread: Thread) =
        thread.isParked() && thread.stackTrace.any { it.className == RTCEngine::class.java.name && it.methodName == "closeResources" }

    @Test
    fun disconnectWaitsForTeardownRunningOnAnotherThread() = runTest {
        connect()
        swallowServerLeave()
        val entered = CountDownLatch(1)
        val gate = CountDownLatch(1)
        val blocker = blockTeardownAtDisconnected(entered, gate)
        val first = thread(name = "teardown") { room.disconnect() }
        try {
            assertTrue("The teardown never started.", entered.await(5, TimeUnit.SECONDS))
            val secondDone = CountDownLatch(1)
            val second = thread(name = "second-disconnect") {
                room.disconnect()
                secondDone.countDown()
            }
            assertFalse("disconnect() returned while the teardown was still running", secondDone.await(300, TimeUnit.MILLISECONDS))
            gate.countDown()
            assertTrue(secondDone.await(5, TimeUnit.SECONDS))
            second.join(5_000)
        } finally {
            gate.countDown()
            first.join(5_000)
            blocker.cancel()
        }

        assertFalse(first.isAlive)
        assertEquals(Room.State.DISCONNECTED, room.state)
        assertTrue(component.rtcEngine().isClosed)
    }

    @Test
    fun releaseDuringTeardownReleasesSharedResourcesAfterPeerConnections() = runTest {
        connect()
        swallowServerLeave()
        val disposedAtRelease = probePeerConnectionsAtRelease()
        val entered = CountDownLatch(1)
        val gate = CountDownLatch(1)
        val blocker = blockTeardownAtDisconnected(entered, gate)
        val first = thread(name = "teardown") { room.disconnect() }
        try {
            assertTrue("The teardown never started.", entered.await(5, TimeUnit.SECONDS))
            val released = CountDownLatch(1)
            val releaser = thread(name = "releaser") {
                room.release()
                released.countDown()
            }
            assertFalse("release() returned while the teardown was still running", released.await(300, TimeUnit.MILLISECONDS))
            assertNull("Shared resources were released under live peer connections", disposedAtRelease.get())
            gate.countDown()
            assertTrue(released.await(5, TimeUnit.SECONDS))
            releaser.join(5_000)
        } finally {
            gate.countDown()
            first.join(5_000)
            blocker.cancel()
        }

        assertEquals(true, disposedAtRelease.get())
    }

    /**
     * A release() that a callback of the teardown makes, on the teardown's own thread, cannot wait for
     * it: it is deferred until the teardown has closed the peer connections.
     */
    @Test
    fun releaseFromInsideTheTeardownIsDeferredUntilItFinishes() = runTest {
        connect()
        swallowServerLeave()
        val disposedAtRelease = probePeerConnectionsAtRelease()
        val releasedFrom = AtomicReference<Thread>()
        val hook = coroutineRule.scope.launch(start = CoroutineStart.UNDISPATCHED) {
            room::state.flow.first { it == Room.State.DISCONNECTED }
            releasedFrom.set(Thread.currentThread())
            room.release()
        }
        val teardown = thread(name = "teardown") { room.disconnect() }
        teardown.join(5_000)
        hook.cancel()

        assertFalse(teardown.isAlive)
        assertSame(teardown, releasedFrom.get())
        assertEquals(true, disposedAtRelease.get())
        assertEquals(Room.State.DISCONNECTED, room.state)
    }

    /**
     * A disconnect() that a callback of the teardown makes returns at once: the teardown it would wait
     * for is the one running it.
     */
    @Test
    fun disconnectFromInsideTheTeardownReturns() = runTest {
        connect()
        swallowServerLeave()
        val collector = EventCollector(room.events, coroutineRule.scope)
        val hook = coroutineRule.scope.launch(start = CoroutineStart.UNDISPATCHED) {
            room::state.flow.first { it == Room.State.DISCONNECTED }
            room.disconnect()
        }
        val teardown = thread(name = "teardown") { room.disconnect() }
        teardown.join(5_000)
        hook.cancel()

        assertFalse(teardown.isAlive)
        assertEquals(Room.State.DISCONNECTED, room.state)
        assertEquals(
            listOf(DisconnectReason.CLIENT_INITIATED),
            collector.stopCollecting().filterIsInstance<RoomEvent.Disconnected>().map { it.reason },
        )
    }

    /**
     * Disconnected is posted once the teardown has finished, so its collectors may release the room
     * right away, on whatever thread delivers it.
     */
    @Test
    fun disconnectedCollectorMayReleaseTheRoom() = runTest {
        connect()
        swallowServerLeave()
        val disposedAtRelease = probePeerConnectionsAtRelease()
        val hook = coroutineRule.scope.launch(start = CoroutineStart.UNDISPATCHED) {
            room.events.events.first { it is RoomEvent.Disconnected }
            room.release()
        }
        val teardown = thread(name = "teardown") { room.disconnect() }
        teardown.join(5_000)
        hook.cancel()

        assertFalse(teardown.isAlive)
        assertEquals(true, disposedAtRelease.get())
    }

    /**
     * The wait is bounded. A release() that gives up waiting is deferred until the teardown finishes,
     * rather than freeing the shared resources under the peer connections it is closing.
     */
    @Test
    fun waitIsBoundedAndReleaseIsDeferred() = runTest {
        room.teardownWaitTimeout = 200.milliseconds
        connect()
        swallowServerLeave()
        val disposedAtRelease = probePeerConnectionsAtRelease()
        val entered = CountDownLatch(1)
        val gate = CountDownLatch(1)
        val blocker = blockTeardownAtDisconnected(entered, gate)
        val first = thread(name = "teardown") { room.disconnect() }
        try {
            assertTrue("The teardown never started.", entered.await(5, TimeUnit.SECONDS))
            val waitedMs = AtomicLong(-1)
            val second = thread(name = "second-disconnect") {
                val startedAt = System.nanoTime()
                room.disconnect()
                waitedMs.set(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt))
            }
            second.join(5_000)
            assertFalse(second.isAlive)
            assertTrue("disconnect() waited ${waitedMs.get()} ms", waitedMs.get() in 150 until 2_000)

            val releaser = thread(name = "releaser") { room.release() }
            releaser.join(5_000)
            assertFalse(releaser.isAlive)
            assertNull("Shared resources were released under live peer connections", disposedAtRelease.get())
        } finally {
            gate.countDown()
            first.join(5_000)
            blocker.cancel()
        }

        assertFalse(first.isAlive)
        assertEquals(true, disposedAtRelease.get())
    }

    /**
     * The main thread never waits for a teardown running elsewhere, and a release() made there is
     * deferred until that teardown finishes.
     */
    @Test
    fun mainThreadNeverWaits() = runTest {
        connect()
        swallowServerLeave()
        val disposedAtRelease = probePeerConnectionsAtRelease()
        val mainThread = AtomicReference<Thread>()
        room.isMainThread = { Thread.currentThread() === mainThread.get() }
        val entered = CountDownLatch(1)
        val gate = CountDownLatch(1)
        val blocker = blockTeardownAtDisconnected(entered, gate)
        val first = thread(name = "teardown") { room.disconnect() }
        try {
            assertTrue("The teardown never started.", entered.await(5, TimeUnit.SECONDS))
            val disconnectMs = AtomicLong(-1)
            val releaseMs = AtomicLong(-1)
            val main = thread(start = false, name = "main") {
                var startedAt = System.nanoTime()
                room.disconnect()
                disconnectMs.set(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt))
                startedAt = System.nanoTime()
                room.release()
                releaseMs.set(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt))
            }
            mainThread.set(main)
            main.start()
            main.join(5_000)

            assertFalse(main.isAlive)
            // Waiting would take until the teardown wait timeout, 10 s.
            assertTrue("disconnect() took ${disconnectMs.get()} ms on the main thread", disconnectMs.get() in 0 until 1_000)
            assertTrue("release() took ${releaseMs.get()} ms on the main thread", releaseMs.get() in 0 until 1_000)
            assertNull("Shared resources were released under live peer connections", disposedAtRelease.get())
        } finally {
            gate.countDown()
            first.join(5_000)
            blocker.cancel()
        }

        assertEquals(true, disposedAtRelease.get())
    }

    /**
     * A switch replaced by a newer one still tears the old transport down after it lost its place: the
     * engine is already marked closed, so the room's teardown closes nothing, and release() must wait
     * for that switch rather than free the factory under the old peer connections.
     */
    @Test
    fun releaseDuringAReplacedSwitchWaitsForItsPeerConnections() = runTest {
        connect()
        val subscriber = getSubscriberPeerConnection()
        val disposedAtRelease = probePeerConnectionsAtRelease()
        // The first switch's transport teardown then waits here, with the publisher released and the
        // subscriber not yet, for as long as the test needs.
        val releaseSubscriber = CountDownLatch(1)
        subscriber.onDispose = {
            subscriber.onDispose = null
            releaseSubscriber.await(10, TimeUnit.SECONDS)
        }

        // Started from inside an unconfined event loop, the switch's job is queued until switchRoom
        // waits for it, so it runs outside the room's state lock, as on the IO dispatcher in production.
        val firstSwitch = thread(name = "first-switch") {
            runBlocking {
                withContext(coroutineRule.dispatcher) { room.switchRoom("ws://www.example-b.com", "token_b") }
            }
        }
        val released = CountDownLatch(1)
        val (secondSwitch, releaser) = try {
            awaitBounded(message = "The first switch never reached its transport teardown") { isWaitingInTransportTeardown(firstSwitch) }
            // A second switch replaces the first and waits for the switch mutex the first one holds.
            val second = thread(name = "second-switch") {
                runBlocking { room.switchRoom("ws://www.example-c.com", "token_c") }
            }
            awaitBounded(message = "The second switch never waited for the first") { second.isParked() }
            val releasing = thread(name = "releaser") {
                room.release()
                released.countDown()
            }
            assertFalse(
                "release() went on while the replaced switch still held its peer connections",
                released.await(300, TimeUnit.MILLISECONDS),
            )
            second to releasing
        } finally {
            releaseSubscriber.countDown()
        }
        assertTrue(released.await(5, TimeUnit.SECONDS))
        releaser.join(5_000)
        firstSwitch.join(5_000)
        secondSwitch.join(5_000)

        assertFalse(firstSwitch.isAlive)
        assertFalse(secondSwitch.isAlive)
        assertEquals(true, disposedAtRelease.get())
        assertEquals(Room.State.DISCONNECTED, room.state)
    }

    /**
     * A teardown whose engine close could not release the peer connections leaves the factory and the
     * recorder alone: they may still be in use by those connections.
     */
    @Test
    fun releaseKeepsTheFactoryWhenThePeerConnectionsCouldNotBeReleased() = runTest {
        connect()
        val publisher = getPublisherPeerConnection()
        publisher.onDispose = {
            publisher.onDispose = null
            throw IllegalStateException("PeerConnection dispose failed")
        }
        val factoryReleased = AtomicBoolean(false)
        component.closeableManager().registerClosable { factoryReleased.set(true) }
        sdkFailures.expect("RTCEngine.teardown")

        room.release()

        assertEquals(Room.State.DISCONNECTED, room.state)
        assertTrue(component.rtcEngine().hasLiveTransport)
        assertFalse("The factory was released under live peer connections", factoryReleased.get())
    }

    /**
     * App code that the engine runs inline while it closes the session, here a publish that the
     * reconnect job's give-up aborts, holds the engine's session lock. A release() from there must not
     * tear down or release anything under that close: the room is released once the teardown that
     * follows the close has finished.
     */
    @Test
    fun releaseFromInsideAnEngineCloseReleasesAfterThePeerConnections() = runTest {
        connect()
        val disposedAtRelease = probePeerConnectionsAtRelease()
        // The server never answers the publish, which waits until the engine aborts it.
        wsFactory.registerSignalRequestHandler { it.hasAddTrack() }
        room.reconnectPolicy = policy { null }
        val releasedOn = AtomicReference<Thread>()
        val publish = coroutineRule.scope.launch(start = CoroutineStart.UNDISPATCHED) {
            val track = room.localParticipant.createAudioTrack()
            if (!room.localParticipant.publishAudioTrack(track)) {
                releasedOn.set(Thread.currentThread())
                room.release()
            }
        }
        assertFalse("The publish did not wait for the server.", publish.isCompleted)

        // The reconnect job runs on this thread and gives up at once: its close aborts the publish.
        val giveUp = thread(name = "reconnect-runner") { disconnectPeerConnection() }
        giveUp.join(5_000)

        assertFalse(giveUp.isAlive)
        assertTrue(publish.isCompleted)
        assertSame(giveUp, releasedOn.get())
        assertEquals(Room.State.DISCONNECTED, room.state)
        assertEquals(true, disposedAtRelease.get())
    }

    /**
     * A deferred release() and one that waited are both let go when the teardown finishes; the shared
     * resources are still released once.
     */
    @Test
    fun concurrentReleasesReleaseOnce() = runTest {
        connect()
        swallowServerLeave()
        val recorder = component.audioRecordPrewarmer()
        val shutdowns = AtomicInteger()
        recorder.onStop = {
            val fromShutdown = Thread.currentThread().stackTrace.any {
                it.className == AudioRecorderGate::class.java.name && it.methodName == "shutdown"
            }
            if (fromShutdown) {
                shutdowns.incrementAndGet()
            }
        }
        val mainThread = AtomicReference<Thread>()
        room.isMainThread = { Thread.currentThread() === mainThread.get() }
        val entered = CountDownLatch(1)
        val gate = CountDownLatch(1)
        val blocker = blockTeardownAtDisconnected(entered, gate)
        val first = thread(name = "teardown") { room.disconnect() }
        var waiter: Thread? = null
        try {
            assertTrue("The teardown never started.", entered.await(5, TimeUnit.SECONDS))
            // On the main thread release() cannot wait: it is deferred to the end of the teardown.
            val main = thread(start = false, name = "main") { room.release() }
            mainThread.set(main)
            main.start()
            main.join(5_000)
            assertFalse(main.isAlive)
            // Elsewhere it waits, and is let go at the same moment.
            waiter = thread(name = "waiting-release") { room.release() }
            awaitBounded { waiter.isParked() || !waiter.isAlive }
        } finally {
            gate.countDown()
            first.join(5_000)
            waiter?.join(5_000)
            blocker.cancel()
        }

        assertFalse(first.isAlive)
        assertEquals(false, waiter?.isAlive)
        assertEquals(1, shutdowns.get())
    }

    /**
     * A disconnect() on a thread with an interrupt pending still tears the room down, and leaves the
     * interrupt for the caller.
     */
    @Test
    fun disconnectOnAnInterruptedThreadTearsDownAndKeepsTheInterrupt() = runTest {
        connect()
        swallowServerLeave()
        val collector = EventCollector(room.events, coroutineRule.scope)
        val outcome = AtomicReference<Result<Unit>>()
        val keptInterrupt = AtomicBoolean(false)
        val disconnecting = thread(name = "interrupted") {
            Thread.currentThread().interrupt()
            outcome.set(runCatching { room.disconnect() })
            keptInterrupt.set(Thread.interrupted())
        }
        disconnecting.join(5_000)

        assertFalse(disconnecting.isAlive)
        assertEquals(null, outcome.get().exceptionOrNull())
        assertTrue("The caller's interrupt was lost", keptInterrupt.get())
        assertEquals(Room.State.DISCONNECTED, room.state)
        assertTrue(component.rtcEngine().isClosed)
        assertEquals(
            listOf(DisconnectReason.CLIENT_INITIATED),
            collector.stopCollecting().filterIsInstance<RoomEvent.Disconnected>().map { it.reason },
        )
    }

    /**
     * A server Leave first closes the engine, then reports to the room. A report that cannot tear the
     * room down (here an interrupt pending on the thread that delivers the Leave) would leave the room
     * connected on a closed engine, with nothing left to end it.
     */
    @Test
    fun serverLeaveOnAnInterruptedThreadStillEndsTheRoom() = runTest {
        connect()
        val collector = EventCollector(room.events, coroutineRule.scope)
        val leave = with(LivekitRtc.LeaveRequest.newBuilder()) {
            action = LivekitRtc.LeaveRequest.Action.DISCONNECT
            reason = livekit.LivekitModels.DisconnectReason.SERVER_SHUTDOWN
            build()
        }
        val signalThread = thread(name = "interrupted-signal") {
            Thread.currentThread().interrupt()
            component.rtcEngine().onLeave(leave)
            Thread.interrupted()
        }
        signalThread.join(5_000)

        assertFalse(signalThread.isAlive)
        assertTrue(component.rtcEngine().isClosed)
        assertEquals(Room.State.DISCONNECTED, room.state)
        assertEquals(
            listOf(DisconnectReason.SERVER_SHUTDOWN),
            collector.stopCollecting().filterIsInstance<RoomEvent.Disconnected>().map { it.reason },
        )
    }

    /**
     * A transport callback (or the reconnect job) that read the state just before the teardown wrote
     * DISCONNECTED writes CONNECTED (or RECONNECTING) after it, at the latest while the engine closes.
     * The teardown still ends DISCONNECTED: otherwise the next connect() is refused, and an app that
     * checks the state takes the Disconnected it gets for a stale one.
     *
     * White-box: such a callback checks the state and writes it a few instructions apart, with nothing
     * that could hold it in between. So the test writes the state as that callback would, from inside
     * the engine close, where the close stops the transport's users: only a restore after the close
     * undoes that write.
     */
    @Test
    fun stateWrittenOverDuringTheTeardownEndsDisconnected() = runTest {
        connect()
        swallowServerLeave()
        val collector = EventCollector(room.events, coroutineRule.scope)
        val room = room
        val stateWrittenOver = AtomicReference<Room.State>()
        component.rtcEngine().listener = object : RTCEngine.Listener by room {
            override fun onTransportClosing() {
                room.onTransportClosing()
                if (stateWrittenOver.compareAndSet(null, room.state)) {
                    (room::state.flow as MutableStateFlow<Room.State>).value = Room.State.CONNECTED
                }
            }
        }
        val teardown = thread(name = "teardown") { room.disconnect() }
        teardown.join(5_000)

        assertFalse(teardown.isAlive)
        assertEquals("The racing write did not write over DISCONNECTED.", Room.State.DISCONNECTED, stateWrittenOver.get())
        assertEquals(Room.State.DISCONNECTED, room.state)
        assertEquals(
            listOf(DisconnectReason.CLIENT_INITIATED),
            collector.stopCollecting().filterIsInstance<RoomEvent.Disconnected>().map { it.reason },
        )
        connect()
        assertEquals(Room.State.CONNECTED, room.state)
    }

    /**
     * A disconnect() never fails because the app's logger does: here one on the main thread, which
     * does not wait for the teardown running elsewhere, and logs that it does not.
     */
    @Test
    fun disconnectThatDoesNotWaitSurvivesAFailingLogger() = runTest {
        connect()
        swallowServerLeave()
        val mainThread = AtomicReference<Thread>()
        room.isMainThread = { Thread.currentThread() === mainThread.get() }
        val entered = CountDownLatch(1)
        val gate = CountDownLatch(1)
        val blocker = blockTeardownAtDisconnected(entered, gate)
        val first = thread(name = "teardown") { room.disconnect() }
        val outcome = AtomicReference<Result<Unit>>()
        try {
            assertTrue("The teardown never started.", entered.await(5, TimeUnit.SECONDS))
            val main = thread(start = false, name = "main") { outcome.set(runCatching { room.disconnect() }) }
            mainThread.set(main)
            withLoggerFailingOn(main) {
                main.start()
                main.join(5_000)
            }
            assertFalse(main.isAlive)
        } finally {
            gate.countDown()
            first.join(5_000)
            blocker.cancel()
        }

        assertEquals(null, outcome.get().exceptionOrNull())
        assertFalse(first.isAlive)
        assertEquals(Room.State.DISCONNECTED, room.state)
    }

    /**
     * Runs [block] with an app logger that throws on [thread], and logs as before on every other one.
     */
    private fun withLoggerFailingOn(thread: Thread, block: () -> Unit) {
        val previousLogger = LKLog.logger
        val previousLevel = LKLog.loggingLevel
        LKLog.logger = object : LKLog.Logger {
            override fun log(priority: LoggingLevel, t: Throwable?, message: String) {
                if (Thread.currentThread() === thread) {
                    throw IllegalStateException("The app's logger failed.")
                }
                previousLogger?.log(priority, t, message)
            }
        }
        LKLog.loggingLevel = LoggingLevel.VERBOSE
        try {
            block()
        } finally {
            LKLog.logger = previousLogger
            LKLog.loggingLevel = previousLevel
        }
    }

    /**
     * Holds the queued disconnect of [disconnectQueuedBehindANewConnectCancelsItsAttempt] and
     * [disconnectQueuedBehindASwitchCancelsIt] after it cancelled what was in flight, right before it
     * takes the state lock.
     */
    private fun holdQueuedDisconnect(queued: CountDownLatch, proceed: CountDownLatch) {
        room.beforeTeardownLock = {
            // In a coroutine, debug mode appends the coroutine's name to the thread's.
            if (Thread.currentThread().name.startsWith(QUEUED_DISCONNECT_THREAD)) {
                queued.countDown()
                proceed.await(10, TimeUnit.SECONDS)
            }
        }
    }

    /**
     * Answers the newest socket's join as soon as a teardown posts Disconnected: a join answer that
     * lands while a teardown runs.
     */
    private fun answerJoinWhenDisconnected(joinResponse: LivekitRtc.SignalResponse): Job {
        return coroutineRule.scope.launch(start = CoroutineStart.UNDISPATCHED) {
            room.events.events.first { it is RoomEvent.Disconnected }
            wsFactory.listener.onOpen(wsFactory.ws, createOpenResponse(wsFactory.request))
            simulateMessageFromServer(joinResponse)
        }
    }

    /**
     * An app disconnect() that queued for the state lock behind a new connect() must not tear the new
     * session down while its connection attempt still runs: it cancels and joins that attempt first.
     * Otherwise the attempt can finish its join after the engine close, which then had nothing to
     * close, and leave a live session on a disconnected room.
     */
    @Test
    fun disconnectQueuedBehindANewConnectCancelsItsAttempt() = runTest {
        connect()
        val firstSession = room.sessionId
        swallowServerLeave()
        val queued = CountDownLatch(1)
        val proceed = CountDownLatch(1)
        holdQueuedDisconnect(queued, proceed)
        val disconnecting = thread(name = QUEUED_DISCONNECT_THREAD) { room.disconnect() }
        val connectOutcome = AtomicReference<Result<Unit>>()
        val (connecting, answerer) = try {
            assertTrue("The disconnect never got to the state lock.", queued.await(5, TimeUnit.SECONDS))
            // Meanwhile the server ends the session, and the app connects again at once.
            thread(name = "server-leave") { room.onEngineDisconnected(DisconnectReason.SERVER_SHUTDOWN, firstSession) }.join(5_000)
            assertEquals(Room.State.DISCONNECTED, room.state)
            val socketsBefore = wsFactory.createdWebSocketCount
            val connectingApp = thread(name = "connect") {
                connectOutcome.set(runBlocking { runCatching { room.connect(TestData.EXAMPLE_URL, "token") }.map { } })
            }
            awaitBounded(message = "The new connect never waited for its join") {
                room.state == Room.State.CONNECTING && wsFactory.createdWebSocketCount > socketsBefore && connectingApp.isParked()
            }
            connectingApp to answerJoinWhenDisconnected(TestData.JOIN)
        } finally {
            proceed.countDown()
        }
        disconnecting.join(5_000)
        connecting.join(5_000)
        answerer.cancel()

        assertFalse(disconnecting.isAlive)
        assertFalse(connecting.isAlive)
        assertTrue(
            "The new connect did not end as a cancellation: ${connectOutcome.get()}",
            connectOutcome.get()?.exceptionOrNull() is CancellationException,
        )
        assertEquals(Room.State.DISCONNECTED, room.state)
        assertTrue("A session is open on a disconnected room", component.rtcEngine().isClosed)
        assertFalse(component.rtcEngine().hasLiveTransport)
    }

    /**
     * The same for a disconnect() queued behind a switchRoom(): it cancels and joins the switch first.
     */
    @Test
    fun disconnectQueuedBehindASwitchCancelsIt() = runTest {
        connect()
        swallowServerLeave()
        val queued = CountDownLatch(1)
        val proceed = CountDownLatch(1)
        holdQueuedDisconnect(queued, proceed)
        val disconnecting = thread(name = QUEUED_DISCONNECT_THREAD) { room.disconnect() }
        val switchOutcome = AtomicReference<Result<Unit>>()
        val (switching, answerer) = try {
            assertTrue("The disconnect never got to the state lock.", queued.await(5, TimeUnit.SECONDS))
            val socketsBefore = wsFactory.createdWebSocketCount
            val switchingApp = thread(name = "switch") {
                switchOutcome.set(runBlocking { room.switchRoom("ws://www.example2.com", "token_b") })
            }
            awaitBounded(message = "The switch never waited for its join") {
                room.state == Room.State.SWITCHING && wsFactory.createdWebSocketCount > socketsBefore && switchingApp.isParked()
            }
            switchingApp to answerJoinWhenDisconnected(TestData.JOIN_B)
        } finally {
            proceed.countDown()
        }
        disconnecting.join(5_000)
        switching.join(5_000)
        answerer.cancel()

        assertFalse(disconnecting.isAlive)
        assertFalse(switching.isAlive)
        assertEquals(true, switchOutcome.get()?.isFailure)
        assertEquals(Room.State.DISCONNECTED, room.state)
        assertTrue("A session is open on a disconnected room", component.rtcEngine().isClosed)
        assertFalse(component.rtcEngine().hasLiveTransport)
    }

    private companion object {
        const val QUEUED_DISCONNECT_THREAD = "queued-disconnect"
    }
}
