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

import io.livekit.android.events.RoomEvent
import io.livekit.android.room.ConnectionState
import io.livekit.android.room.ReconnectType
import io.livekit.android.room.track.LocalAudioTrack
import io.livekit.android.room.track.LocalAudioTrackOptions
import io.livekit.android.room.track.MicrophoneFailure
import io.livekit.android.room.track.Track
import io.livekit.android.room.track.TrackException
import io.livekit.android.room.track.TrackPublication
import io.livekit.android.test.MockE2ETest
import io.livekit.android.test.events.EventCollector
import io.livekit.android.test.mock.SignalRequestHandler
import io.livekit.android.test.mock.TestData
import io.livekit.android.test.mock.audio.FakeAudioRecordPrewarmer
import io.livekit.android.util.flow
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.async
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.StandardTestDispatcher
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runCurrent
import livekit.LivekitRtc
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertSame
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import kotlin.concurrent.thread

/**
 * libwebrtc must never be left to open the microphone on its own: every path that makes it
 * start recording is refused when the recorder cannot be started from Java first.
 */
@ExperimentalCoroutinesApi
@RunWith(RobolectricTestRunner::class)
class MicrophoneRecorderMockE2ETest : MockE2ETest() {

    private lateinit var recorder: FakeAudioRecordPrewarmer

    @Before
    fun setupRecorder() {
        recorder = component.audioRecordPrewarmer()
    }

    private fun micPublication() = room.localParticipant.getTrackPublication(Track.Source.MICROPHONE)

    private fun trackPublished(cid: String) = with(LivekitRtc.SignalResponse.newBuilder()) {
        trackPublished = with(LivekitRtc.TrackPublishedResponse.newBuilder()) {
            this.cid = cid
            track = TestData.LOCAL_AUDIO_TRACK
            build()
        }
        build()
    }

    private val resumeLeave = with(LivekitRtc.SignalResponse.newBuilder()) {
        leave = with(LivekitRtc.LeaveRequest.newBuilder()) {
            action = LivekitRtc.LeaveRequest.Action.RESUME
            build()
        }
        build()
    }

    /**
     * Keeps the server from answering AddTrack requests, so a publish waits for it with its sender
     * and its recorder hold in place. Holds on to the first request it swallowed.
     */
    private inner class AddTrackSwallower {
        var held: LivekitRtc.SignalRequest? = null
            private set

        private val handler: SignalRequestHandler = { request ->
            request.hasAddTrack().also { swallowed ->
                if (swallowed && held == null) {
                    held = request
                }
            }
        }

        fun install() = apply { wsFactory.registerSignalRequestHandler(handler) }

        fun uninstall() = wsFactory.unregisterSignalRequestHandler(handler)

        fun heldCid(): String = checkNotNull(held) { "No AddTrack was sent." }.addTrack.cid
    }

    @Test
    fun enablingTheMicStartsTheRecorderBeforePublishing() = runTest {
        connect()

        assertTrue(room.localParticipant.setMicrophoneEnabled(true))

        assertNotNull(micPublication())
        assertTrue(recorder.isRecording)
    }

    @Test
    fun enablingTheMicIsRefusedWhenTheMicrophoneIsBusy() = runTest {
        connect()
        recorder.canRecord = false
        val requestsBefore = wsFactory.ws.sentRequests.size
        val collector = EventCollector(room.events, coroutineRule.scope)

        assertFalse(room.localParticipant.setMicrophoneEnabled(true))
        advanceUntilIdle()

        assertNull(micPublication())
        assertEquals("nothing was sent to the server", requestsBefore, wsFactory.ws.sentRequests.size)
        val failure = collector.stopCollecting()
            .filterIsInstance<RoomEvent.TrackPublicationFailed>()
            .single()
        assertEquals(
            MicrophoneFailure.RECORDER_UNAVAILABLE,
            (failure.e as TrackException.MicrophoneUnavailableException).reason,
        )
    }

    @Test
    fun enablingTheMicIsRefusedWithoutPermissionAndNeverTouchesTheRecorder() = runTest {
        connect()
        recorder.permissionGranted = false

        assertFalse(room.localParticipant.setMicrophoneEnabled(true))

        assertNull(micPublication())
        assertEquals(0, recorder.prewarmCount)
    }

    @Test
    fun micCanBeEnabledOnceTheMicrophoneIsFreeAgain() = runTest {
        connect()
        recorder.canRecord = false
        assertFalse(room.localParticipant.setMicrophoneEnabled(true))

        recorder.canRecord = true

        assertTrue(room.localParticipant.setMicrophoneEnabled(true))
        assertNotNull(micPublication())
    }

    @Test
    fun unmutingIsRefusedWhenTheMicrophoneIsBusy() = runTest {
        connect()
        room.localParticipant.setMicrophoneEnabled(true)
        room.localParticipant.setMicrophoneEnabled(false)
        recorder.canRecord = false

        assertFalse(room.localParticipant.setMicrophoneEnabled(true))

        assertTrue(micPublication()!!.muted)
        assertFalse(micPublication()!!.track!!.enabled)
    }

    @Test
    fun unmutingStartsTheRecorderAgain() = runTest {
        connect()
        room.localParticipant.setMicrophoneEnabled(true)
        room.localParticipant.setMicrophoneEnabled(false)
        // What libwebrtc does on mute.
        recorder.stop()

        assertTrue(room.localParticipant.setMicrophoneEnabled(true))

        assertFalse(micPublication()!!.muted)
        assertTrue(recorder.isRecording)
    }

    @Test
    fun stoppingThePrewarmDoesNotStopAPublishedMicrophone() = runTest {
        connect()
        room.localParticipant.setMicrophoneEnabled(true)

        (micPublication()!!.track as LocalAudioTrack).stopPrewarm()

        assertTrue(recorder.isRecording)
    }

    @Test
    fun retainedDisconnectLeavesNoRecorderRunning() = runTest {
        connect()
        room.keepLocalMediaOnDisconnect = true
        room.localParticipant.setMicrophoneEnabled(true)

        room.disconnect()

        assertFalse(recorder.isRecording)
    }

    @Test
    fun releaseStopsARecorderThatWasOnlyPrewarmed() = runTest {
        val track = room.localParticipant.createAudioTrack(options = LocalAudioTrackOptions())
        assertTrue(track.prewarm())
        assertTrue(recorder.isRecording)

        room.release()

        assertFalse(recorder.isRecording)
        assertFalse("the recorder stays down after release", track.prewarm())
    }

    /**
     * The session ends while the publish starts the recorder (an app disconnect or a server
     * Leave). The publish is refused, and the recorder it started is not left running for a
     * session that no longer exists.
     */
    @Test
    fun publishWhoseSessionEndsWhileTheRecorderStartsLeavesNoRecorderRunning() = runTest {
        connect()
        val engine = component.rtcEngine()
        val track = room.localParticipant.createAudioTrack()
        recorder.onPrewarm = {
            recorder.onPrewarm = null
            // On the same thread: the gate's lock is reentrant, so the close runs right here.
            engine.close()
        }

        assertFalse(room.localParticipant.publishAudioTrack(track))

        assertFalse(recorder.isRecording)
    }

    /**
     * On the legacy path the sender is only added once the server answered the AddTrack. A
     * transport that closed meanwhile (a full reconnect's teardown) may have stopped the recorder
     * the publish started, so the publish must not add its sender with that recorder.
     */
    @Test
    fun microphonePublishIsRefusedWhenItsTransportClosedBeforeTheSenderWasAdded() = runTest {
        connect()
        room.localParticipant.setEnabledPublishCodecs(emptyList())
        val addTracks = AddTrackSwallower().install()

        val enabled = async(StandardTestDispatcher(testScheduler)) {
            room.localParticipant.setMicrophoneEnabled(true)
        }
        runCurrent()
        val cid = addTracks.heldCid()
        component.audioRecorderGate().onTransportClosed()

        addTracks.uninstall()
        simulateMessageFromServer(trackPublished(cid))
        runCurrent()

        assertFalse(enabled.await())
        assertTrue(getPublisherPeerConnection().transceivers.isEmpty())
        assertFalse(recorder.isRecording)
    }

    /**
     * Two publishes of the same microphone track at once, for example the reconnect's republish
     * of a parked publication and the app enabling the microphone. The second one fails as a
     * duplicate; giving back its own hold must leave the first one's in place.
     */
    @Test
    fun concurrentPublishesOfOneMicKeepTheRecorder() = runTest {
        connect()
        val addTracks = AddTrackSwallower().install()
        val mic = room.localParticipant.getOrCreateDefaultAudioTrack()

        val firstPublish = async(StandardTestDispatcher(testScheduler)) {
            room.localParticipant.publishAudioTrack(mic)
        }
        runCurrent()
        val cid = addTracks.heldCid()

        assertFalse(room.localParticipant.setMicrophoneEnabled(true))

        addTracks.uninstall()
        simulateMessageFromServer(trackPublished(cid))
        runCurrent()

        assertTrue(firstPublish.await())
        assertTrue(recorder.isRecording)
    }

    /**
     * A resume Leave fails the pending publish while its sender is already on the publisher. The
     * rollback leaves that sender alone (the session ended), and the resume that follows keeps
     * this publisher and renegotiates the sender, which makes native code record for it. So the
     * recorder must keep running until that transport is gone.
     */
    @Test
    fun publishAbortedWhileItsSenderStaysOnTheResumedPublisherKeepsTheRecorder() = runTest {
        connect()
        val addTracks = AddTrackSwallower().install()

        val enabled = async(StandardTestDispatcher(testScheduler)) {
            room.localParticipant.setMicrophoneEnabled(true)
        }
        runCurrent()
        addTracks.heldCid()
        val publisher = getPublisherPeerConnection()
        assertEquals(1, publisher.transceivers.size)

        simulateMessageFromServer(resumeLeave)
        runCurrent()

        assertFalse(enabled.await())
        assertEquals("the sender stays attached", 0, publisher.removeTrackCount.get())
        assertTrue("native code may still record for that sender", recorder.isRecording)

        addTracks.uninstall()
        room.disconnect()

        assertFalse(recorder.isRecording)
    }

    /**
     * An unpublish while the connection resumes cannot detach the sender: it stays on the
     * publisher the resume keeps and renegotiates. So the recorder keeps running until that
     * transport is gone, even with a stop pending.
     */
    @Test
    fun unpublishDuringAResumeKeepsTheRecorderForTheSenderLeftBehind() = runTest {
        room.setReconnectionType(ReconnectType.FORCE_SOFT_RECONNECT)
        connect()
        assertTrue(room.localParticipant.setMicrophoneEnabled(true))
        val track = micPublication()!!.track as LocalAudioTrack
        // Deferred while the track is published.
        track.stopPrewarm()
        disconnectPeerConnection()
        testScheduler.advanceTimeBy(1000)
        assertEquals(ConnectionState.RESUMING, component.rtcEngine().connectionState)

        room.localParticipant.unpublishTrack(track)

        assertEquals("the sender stays attached", 0, getPublisherPeerConnection().removeTrackCount.get())
        assertTrue(recorder.isRecording)

        room.disconnect()

        assertFalse(recorder.isRecording)
    }

    /**
     * A publish that throws after its publication was added (here from the app's listener) still
     * leaves a published track, whose recorder must keep running.
     */
    @Test
    fun publishThatThrowsAfterItsTrackIsPublishedKeepsTheRecorder() = runTest {
        connect()
        val track = room.localParticipant.createAudioTrack()
        val listener = object : LocalParticipant.PublishListener {
            override fun onPublishSuccess(publication: TrackPublication) {
                throw IllegalStateException("App listener failed")
            }
        }

        val failure = try {
            room.localParticipant.publishAudioTrack(track, publishListener = listener)
            null
        } catch (e: IllegalStateException) {
            e
        }

        assertEquals("App listener failed", failure?.message)
        assertNotNull(micPublication())
        assertTrue(recorder.isRecording)
        // The publication still holds the recorder: a stop waits for the unpublish.
        track.stopPrewarm()
        assertTrue(recorder.isRecording)
        room.localParticipant.unpublishTrack(track)
        assertFalse(recorder.isRecording)
    }

    /**
     * An unpublish that finds a microphone publication the moment it appears, before its publish has
     * returned (from another thread; here from an app collector of the publications, which runs
     * inline on the publishing thread), gives back that publication's recorder hold. A hold left
     * behind would keep the microphone on with nothing published.
     */
    @Test
    fun unpublishOfAMicrophonePublicationThatJustAppearedGivesBackItsHold() = runTest {
        connect()
        val mic = room.localParticipant.createAudioTrack()
        val unpublished = AtomicBoolean(false)
        val unpublisher = coroutineRule.scope.launch(start = CoroutineStart.UNDISPATCHED) {
            room.localParticipant::trackPublications.flow.first { publications -> publications.values.any { it.track === mic } }
            room.localParticipant.unpublishTrack(mic)
            unpublished.set(true)
        }
        val publishing = thread(name = "publish") { runBlocking { room.localParticipant.publishAudioTrack(mic) } }
        publishing.join(5_000)
        unpublisher.cancel()

        assertFalse(publishing.isAlive)
        assertTrue("The unpublish never ran.", unpublished.get())
        assertNull(micPublication())
        mic.stopPrewarm()
        assertFalse("The unpublished microphone kept the recorder running.", recorder.isRecording)
    }

    /**
     * The other way round: a publish of the same microphone that completes while its unpublish is
     * still on its way (here from an app collector that publishes it again at once, inline on the
     * unpublishing thread). The unpublish gives back the hold of the publication it removed, never
     * the new publication's.
     */
    @Test
    fun publishDuringAnUnpublishOfTheSameMicrophoneKeepsItsHold() = runTest {
        connect()
        assertTrue(room.localParticipant.setMicrophoneEnabled(true))
        val mic = micPublication()!!.track as LocalAudioTrack
        val republished = AtomicReference<Boolean>()
        val republisher = coroutineRule.scope.launch(start = CoroutineStart.UNDISPATCHED) {
            room.localParticipant::trackPublications.flow.first { publications -> publications.values.none { it.track === mic } }
            republished.set(runBlocking { room.localParticipant.publishAudioTrack(mic) })
        }
        val unpublishing = thread(name = "unpublish") { room.localParticipant.unpublishTrack(mic, stopOnUnpublish = false) }
        unpublishing.join(5_000)
        republisher.cancel()

        assertFalse(unpublishing.isAlive)
        assertEquals(true, republished.get())
        assertSame(mic, micPublication()?.track)
        // The new publication holds the recorder: a stop waits for its unpublish.
        mic.stopPrewarm()
        assertTrue("The new publication lost its hold on the recorder.", recorder.isRecording)
    }
}
