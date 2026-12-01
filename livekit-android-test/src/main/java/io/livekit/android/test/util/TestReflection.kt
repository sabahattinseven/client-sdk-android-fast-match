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

package io.livekit.android.test.util

import io.livekit.android.audio.AudioRecorderGate
import io.livekit.android.room.RTCEngine
import io.livekit.android.room.SignalClient
import io.livekit.android.room.participant.LocalParticipant
import io.livekit.android.room.track.LocalTrackPublication
import io.livekit.android.room.track.Track
import kotlinx.coroutines.Job
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.sync.Mutex
import livekit.LivekitRtc
import org.junit.Assert.fail
import java.util.concurrent.TimeUnit
import java.util.concurrent.locks.ReentrantLock

/**
 * The gate's private lock, for example to see whether a thread waits for it
 * ([ReentrantLock.hasQueuedThread]).
 */
fun AudioRecorderGate.lockForTest(): ReentrantLock =
    readPrivateField(AudioRecorderGate::class.java, "lock") as ReentrantLock

/**
 * Requests the signal client has queued and not sent yet, oldest first.
 */
fun SignalClient.queuedRequestsForTest(): List<LivekitRtc.SignalRequest> =
    (readPrivateField(SignalClient::class.java, "requestFlow") as SharedFlow<*>)
        .replayCache
        .map { it as LivekitRtc.SignalRequest }

/**
 * The publications parked for the next republish, or null when none are parked.
 */
fun LocalParticipant.parkedRepublishesForTest(): List<LocalTrackPublication>? =
    (readPrivateField(LocalParticipant::class.java, "republishes") as List<*>?)
        ?.map { it as LocalTrackPublication }

/**
 * The lock that enabling or disabling [source] holds ([LocalParticipant.setMicrophoneEnabled] for the
 * microphone). Held by a test, it parks such a call, and the publish of a connect's
 * `ConnectOptions.audio`/`video`, before it creates or publishes anything.
 */
fun LocalParticipant.publishLockForTest(source: Track.Source): Mutex =
    checkNotNull((readPrivateField(LocalParticipant::class.java, "sourcePubLocks") as Map<*, *>)[source]) as Mutex

/**
 * The reconnect job while one is registered.
 */
fun RTCEngine.reconnectingJobForTest(): Job? =
    readPrivateField(RTCEngine::class.java, "reconnectingJob") as Job?

/**
 * The monitor [RTCEngine.addTrack] enters first, before it registers its waiter and sends the
 * AddTrack. A thread that holds it stops every publish there, after the publish's connection checks.
 * See [isBlockedEnteringAddTrack].
 */
fun RTCEngine.addTrackMonitorForTest(): Any =
    checkNotNull(readPrivateField(RTCEngine::class.java, "pendingTrackResolvers"))

/**
 * Whether [thread] is blocked entering the monitor of [addTrackMonitorForTest].
 */
fun isBlockedEnteringAddTrack(thread: Thread): Boolean {
    if (thread.state != Thread.State.BLOCKED) {
        return false
    }
    val top = thread.stackTrace.firstOrNull() ?: return false
    return top.className == RTCEngine::class.java.name && top.methodName.startsWith("addTrack")
}

/**
 * Blocks the calling thread, polling [condition] every millisecond, until it holds. Fails with
 * [message] when it does not hold within [timeoutMs] of real time.
 */
fun awaitBounded(
    timeoutMs: Long = 5_000,
    message: String = "Condition",
    condition: () -> Boolean,
) {
    val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs)
    while (!condition()) {
        if (System.nanoTime() - deadline > 0) {
            fail("$message did not hold within $timeoutMs ms")
        }
        Thread.sleep(1)
    }
}

private fun Any.readPrivateField(declaringClass: Class<*>, name: String): Any? {
    val field = declaringClass.getDeclaredField(name)
    field.isAccessible = true
    return field.get(this)
}
