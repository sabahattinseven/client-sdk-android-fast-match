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

package io.livekit.android.room.metrics

import io.livekit.android.RoomOptions
import io.livekit.android.room.DefaultsManager
import io.livekit.android.room.RTCEngine
import io.livekit.android.room.track.LocalVideoTrack
import io.livekit.android.room.track.LocalVideoTrackOptions
import io.livekit.android.room.track.Track
import io.livekit.android.room.track.VideoCaptureParameter
import io.livekit.android.test.MockE2ETest
import io.livekit.android.test.mock.MockDataChannel
import io.livekit.android.test.mock.MockEglBase
import io.livekit.android.test.mock.MockRTCThreadToken
import io.livekit.android.test.mock.MockVideoCapturer
import io.livekit.android.test.mock.MockVideoStreamTrack
import io.livekit.android.test.util.awaitBounded
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.TestScope
import livekit.LivekitMetrics.MetricLabel
import livekit.LivekitMetrics.MetricsBatch
import livekit.LivekitMetrics.TimeSeriesMetric
import livekit.LivekitModels.DataPacket
import livekit.org.webrtc.RTCStats
import livekit.org.webrtc.RTCStatsReport
import livekit.org.webrtc.VideoSource
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith
import org.mockito.Mockito.mock
import org.robolectric.RobolectricTestRunner
import kotlin.concurrent.thread

/**
 * The metrics loops read stats from both peer connections once a second and send what they find.
 *
 * [MockE2ETest] turns metrics off when it creates the room, so no test here runs the room's own
 * loop unless it says so. The loops run as children of the test ([collectMetricsFor]), driven
 * through virtual time, and are stopped before the test body ends: a loop still running would keep
 * `runTest` advancing time forever.
 */
@ExperimentalCoroutinesApi
@RunWith(RobolectricTestRunner::class)
class RTCMetricsMockE2ETest : MockE2ETest() {

    /**
     * Crash A: the app disposed a camera track that is still published. Matching the stats to the
     * publication read the disposed track's id, which throws and ended the app. The cached id still
     * names the publication.
     */
    @Test
    fun publisherMetricsSurviveADisposedPublishedTrack() = runTest {
        connect()
        val rtcTrack = MockVideoStreamTrack(id = "camera", strictDisposal = true)
        assertTrue(room.localParticipant.publishVideoTrack(createLocalVideoTrack(rtcTrack)))
        val publication = room.localParticipant.trackPublications.values.single { it.kind == Track.Kind.VIDEO }
        getPublisherPeerConnection().statsReport = publisherVideoReport(
            outbound("OUT-v", trackSource = "MS-v", qualityLimitations = true),
            mediaSource("MS-v", trackIdentifier = "camera"),
            timestampUs = 3_000_456L,
        )
        val reliable = reliableChannel().apply { clearSentBuffers() }

        rtcTrack.dispose()
        collectMetricsFor(seconds = 1)

        val batch = reliable.sentMetrics().single { it.timeSeriesCount > 0 }
        val cpu = batch.timeSeriesList.single { it.label == MetricLabel.CLIENT_VIDEO_PUBLISHER_QUALITY_LIMITATION_DURATION_CPU.number }
        assertEquals(publication.sid, batch.stringAt(cpu.trackSid))
        assertEquals(3_000L, batch.timestampMs)
    }

    /**
     * The metrics protocol counts in milliseconds, libwebrtc's stats in microseconds.
     */
    @Test
    fun metricsTimestampsAreMilliseconds() = runTest {
        connect()
        getSubscriberPeerConnection().statsReport = subscriberAudioReport(timestampUs = 1_700_000_000_123_456L)
        val reliable = reliableChannel().apply { clearSentBuffers() }

        collectMetricsFor(seconds = 1)

        val batch = reliable.sentMetrics().single { it.timeSeriesCount > 0 }
        assertEquals(1_700_000_000_123L, batch.timestampMs)
        val sampleTimestamps = batch.timeSeriesList.flatMap { series -> series.samplesList.map { it.timestampMs } }
        assertTrue(sampleTimestamps.isNotEmpty())
        assertTrue(sampleTimestamps.all { it == 1_700_000_000_123L })
    }

    /**
     * One video stat without quality limitation durations (a layer libwebrtc has not reported on
     * yet) must not drop the series of the others.
     */
    @Test
    fun publisherStatWithoutQualityLimitationsKeepsTheOtherSeries() = runTest {
        connect()
        assertTrue(room.localParticipant.publishVideoTrack(createLocalVideoTrack(MockVideoStreamTrack(id = "camera"))))
        getPublisherPeerConnection().statsReport = publisherVideoReport(
            outbound("OUT-f", trackSource = "MS-v", qualityLimitations = true, rid = "f"),
            outbound("OUT-h", trackSource = "MS-v", qualityLimitations = false, rid = "h"),
            mediaSource("MS-v", trackIdentifier = "camera"),
        )
        val reliable = reliableChannel().apply { clearSentBuffers() }

        collectMetricsFor(seconds = 1)

        val sent = reliable.sentMetrics().flatMap { batch -> batch.timeSeriesList.map { series -> batch to series } }
        assertEquals(3, sent.size)
        assertTrue(sent.all { (batch, series) -> batch.stringAt(series.rid) == "f" })
    }

    /**
     * A video stat whose source belongs to no publication has no track sid to report it under, so
     * it is left out rather than sent without one.
     */
    @Test
    fun publisherStatOfAnUnpublishedTrackIsNotSent() = runTest {
        connect()
        getPublisherPeerConnection().statsReport = publisherVideoReport(
            outbound("OUT-v", trackSource = "MS-v", qualityLimitations = true),
            mediaSource("MS-v", trackIdentifier = "not_published"),
        )
        val reliable = reliableChannel().apply { clearSentBuffers() }

        collectMetricsFor(seconds = 1)

        assertEquals(emptyList<TimeSeriesMetric>(), reliable.sentMetrics().flatMap { it.timeSeriesList })
    }

    /**
     * The opt-out an app sets once, when it creates the room: no loop runs, nothing is sent.
     */
    @Test
    fun roomOptionsDisableMetrics() = runTest {
        room.enableMetrics = true
        room.setRoomOptions(RoomOptions(enableMetrics = false))
        assertFalse(room.enableMetrics)

        connect()
        getSubscriberPeerConnection().statsReport = subscriberAudioReport(timestampUs = 1_000_000L)
        val reliable = reliableChannel().apply { clearSentBuffers() }
        testScheduler.advanceTimeBy(3_000)
        testScheduler.runCurrent()

        assertEquals(emptyList<MetricsBatch>(), reliable.sentMetrics())
    }

    /**
     * Options that leave metrics unset keep what the app chose through the property, which is
     * how apps turn metrics off today.
     */
    @Test
    fun roomOptionsWithoutEnableMetricsKeepTheCurrentValue() = runTest {
        room.enableMetrics = false
        room.setRoomOptions(RoomOptions())
        assertFalse(room.enableMetrics)

        room.enableMetrics = true
        room.setRoomOptions(RoomOptions())
        assertTrue(room.enableMetrics)
    }

    /**
     * A tick that fails while it reads the stats is skipped and reported, and the next tick runs:
     * nothing in libwebrtc's stats should fail the collection.
     */
    @Test
    fun failedMetricsTickIsReportedAndTheLoopGoesOn() = runTest {
        connect()
        val unreadable = object : AbstractMap<String, Any>() {
            override val entries: Set<Map.Entry<String, Any>>
                get() = throw IllegalStateException("Unreadable stats")
        }
        val inbound = RTCStats(1_000_000L, "inbound-rtp", "IN-a", unreadable)
        getSubscriberPeerConnection().statsReport = RTCStatsReport(1_000_000L, mapOf(inbound.id to inbound))
        sdkFailures.expect("RTCMetrics.collect", count = 2)

        collectMetricsFor(seconds = 2)
    }

    /**
     * A batch without series carries nothing, yet takes a reliable sequence number and a slot in the
     * resume buffer.
     */
    @Test
    fun emptyMetricsBatchesAreNotSent() = runTest {
        connect()
        val reliable = reliableChannel().apply { clearSentBuffers() }

        collectMetricsFor(seconds = 2)

        assertEquals(emptyList<MetricsBatch>(), reliable.sentMetrics())
    }

    /**
     * The loops end by themselves once the engine is closed, whichever path closed it.
     */
    @Test
    fun metricsLoopEndsWhenTheEngineCloses() = runTest {
        connect()
        val engine = component.rtcEngine()
        getSubscriberPeerConnection().statsReport = subscriberAudioReport(timestampUs = 1_000_000L)
        val reliable = reliableChannel().apply { clearSentBuffers() }
        room.enableMetrics = true
        val metricsJob = launch { collectMetrics(room, engine) }
        try {
            assertTrue(engine.close())
            testScheduler.advanceTimeBy(1_000)
            testScheduler.runCurrent()

            assertTrue("The loops kept running on a closed engine.", metricsJob.isCompleted)
            assertFalse(metricsJob.isCancelled)
        } finally {
            metricsJob.cancel()
        }
        assertEquals(emptyList<MetricsBatch>(), reliable.sentMetrics())
    }

    /**
     * Stats that arrive once the engine is closing are dropped: the data channel they would go out on
     * is about to be released.
     */
    @Test
    fun metricsCollectedWhileTheEngineClosesAreNotSent() = runTest {
        connect()
        val engine = component.rtcEngine()
        val publisher = getPublisherPeerConnection()
        val subscriber = getSubscriberPeerConnection()
        subscriber.statsReport = subscriberAudioReport(timestampUs = 1_000_000L)
        val reliable = reliableChannel().apply { clearSentBuffers() }
        // Both loops wait for their stats; the close waits for the publisher's before it releases
        // anything.
        publisher.holdStats = true
        subscriber.holdStats = true
        room.enableMetrics = true
        val metricsJob = launch { collectMetrics(room, engine) }
        try {
            testScheduler.advanceTimeBy(1_000)
            testScheduler.runCurrent()
            val closer = thread(name = "closer") { engine.close() }
            awaitBounded { engine.isClosed }

            // On a fresh thread the subscriber loop resumes inline, while the channel is still open.
            thread(name = "subscriber-stats") { subscriber.deliverHeldStats() }.join(5_000)
            thread(name = "publisher-stats") { publisher.deliverHeldStats() }.join(5_000)
            closer.join(5_000)

            assertFalse(closer.isAlive)
            assertEquals(emptyList<MetricsBatch>(), reliable.sentMetrics())
            assertTrue(metricsJob.isCompleted)
        } finally {
            metricsJob.cancel()
            publisher.deliverHeldStats()
            subscriber.deliverHeldStats()
        }
    }

    @Test
    fun turningMetricsOffStopsTheLoop() = runTest {
        connect()
        room.enableMetrics = true
        val metricsJob = launch { collectMetrics(room, component.rtcEngine()) }
        try {
            room.enableMetrics = false
            testScheduler.advanceTimeBy(1_000)
            testScheduler.runCurrent()

            assertTrue("The loops ignored enableMetrics = false.", metricsJob.isCompleted)
        } finally {
            metricsJob.cancel()
        }
    }

    /**
     * What [Room.enableMetrics] promises: turned off mid-session, the room's collection stops within
     * a second.
     */
    @Test
    fun turningMetricsOffStopsTheRoomsCollectionWithinASecond() = runTest {
        room.enableMetrics = true
        connect()
        try {
            assertTrue(room.isCollectingMetrics)

            room.enableMetrics = false
            testScheduler.advanceTimeBy(1_000)
            testScheduler.runCurrent()

            assertFalse(room.isCollectingMetrics)
        } finally {
            room.disconnect()
        }
    }

    /**
     * The room's own loop, started by connect(): one batch per second, and only the one with series.
     */
    @Test
    fun enabledMetricsAreCollectedAfterConnect() = runTest {
        room.setRoomOptions(RoomOptions(enableMetrics = true))
        connect()
        try {
            getSubscriberPeerConnection().statsReport = subscriberAudioReport(timestampUs = 1_000_000L)
            val reliable = reliableChannel().apply { clearSentBuffers() }

            testScheduler.advanceTimeBy(1_000)
            testScheduler.runCurrent()

            assertEquals(1, reliable.sentMetrics().size)
        } finally {
            room.disconnect()
        }
    }

    /**
     * A full reconnect restarts the collection it stopped. One still running is kept: two would send
     * every batch twice.
     */
    @Test
    fun restartingMetricsLeavesOneCollector() = runTest {
        room.enableMetrics = true
        connect()
        try {
            getSubscriberPeerConnection().statsReport = subscriberAudioReport(timestampUs = 1_000_000L)
            val reliable = reliableChannel().apply { clearSentBuffers() }

            room.onPostReconnect(isFullReconnect = true)
            testScheduler.advanceTimeBy(1_000)
            testScheduler.runCurrent()

            assertEquals(1, reliable.sentMetrics().size)
        } finally {
            room.disconnect()
        }
    }

    /**
     * Once the engine is closing, a reconnect still finishing must not start collecting again: the
     * teardown has already stopped the collection, and nothing would stop it a second time.
     */
    @Test
    fun metricsDoNotRestartOnAClosingEngine() = runTest {
        room.enableMetrics = true
        connect()
        try {
            assertTrue(room.isCollectingMetrics)

            assertTrue(component.rtcEngine().close())
            assertFalse("The engine closed under a running collection.", room.isCollectingMetrics)
            room.onPostReconnect(isFullReconnect = true)

            assertFalse(room.isCollectingMetrics)
        } finally {
            room.disconnect()
        }
    }

    /**
     * Runs both metrics loops for [seconds] ticks as a child of the test, then stops them.
     */
    private fun TestScope.collectMetricsFor(seconds: Int) {
        room.enableMetrics = true
        val job = launch { collectMetrics(room, component.rtcEngine()) }
        try {
            repeat(seconds) {
                testScheduler.advanceTimeBy(1_000)
                testScheduler.runCurrent()
            }
        } finally {
            job.cancel()
        }
    }

    private fun reliableChannel() =
        getPublisherPeerConnection().dataChannels[RTCEngine.RELIABLE_DATA_CHANNEL_LABEL] as MockDataChannel

    private fun MockDataChannel.sentMetrics(): List<MetricsBatch> =
        sentPayloads.map { DataPacket.parseFrom(it) }.filter { it.hasMetrics() }.map { it.metrics }

    /** The string a [TimeSeriesMetric] index points at. */
    private fun MetricsBatch.stringAt(index: Int): String =
        getStrData(index - MetricLabel.METRIC_LABEL_PREDEFINED_MAX_VALUE.number)

    private class Stat(val type: String, val id: String, val members: Map<String, Any>)

    private fun outbound(id: String, trackSource: String, qualityLimitations: Boolean, rid: String? = null) = Stat(
        type = "outbound-rtp",
        id = id,
        members = buildMap {
            put("kind", "video")
            put("mediaSourceId", trackSource)
            if (qualityLimitations) {
                put("qualityLimitationDurations", mapOf("cpu" to 1.5, "bandwidth" to 0.25, "other" to 0.0))
            }
            if (rid != null) {
                put("rid", rid)
            }
        },
    )

    private fun mediaSource(id: String, trackIdentifier: String) = Stat(
        type = "media-source",
        id = id,
        members = mapOf("kind" to "video", "trackIdentifier" to trackIdentifier),
    )

    private fun publisherVideoReport(vararg stats: Stat, timestampUs: Long = 1_000_000L) = RTCStatsReport(
        timestampUs,
        stats.associate { it.id to RTCStats(timestampUs, it.type, it.id, it.members) },
    )

    private fun subscriberAudioReport(timestampUs: Long): RTCStatsReport {
        val inbound = RTCStats(
            timestampUs,
            "inbound-rtp",
            "IN-a",
            mapOf<String, Any>("kind" to "audio", "trackIdentifier" to "TR_remote", "concealedSamples" to 10L),
        )
        return RTCStatsReport(timestampUs, mapOf(inbound.id to inbound))
    }

    private fun createLocalVideoTrack(rtcTrack: MockVideoStreamTrack) = LocalVideoTrack(
        capturer = MockVideoCapturer(),
        source = mock(VideoSource::class.java),
        name = "",
        options = LocalVideoTrackOptions(
            isScreencast = false,
            deviceId = null,
            position = null,
            captureParams = VideoCaptureParameter(width = 1280, height = 720, maxFps = 30),
        ),
        rtcTrack = rtcTrack,
        peerConnectionFactory = component.peerConnectionFactory(),
        context = context,
        eglBase = MockEglBase(),
        defaultsManager = DefaultsManager(),
        trackFactory = mock(LocalVideoTrack.Factory::class.java),
        rtcThreadToken = MockRTCThreadToken(),
    )
}
