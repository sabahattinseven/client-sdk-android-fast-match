/*
 * Copyright 2023-2026 LiveKit, Inc.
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

import io.livekit.android.stats.NetworkInfo
import io.livekit.android.stats.NetworkType
import io.livekit.android.test.BaseTest
import io.livekit.android.test.mock.MockWebSocketFactory
import io.livekit.android.test.mock.TestData.EXAMPLE_URL
import io.livekit.android.test.mock.TestData.JOIN
import io.livekit.android.test.mock.TestData.OFFER
import io.livekit.android.test.mock.TestData.PONG
import io.livekit.android.test.mock.TestData.RECONNECT
import io.livekit.android.test.mock.TestData.ROOM_UPDATE
import io.livekit.android.test.util.toPBByteString
import io.livekit.android.util.toOkioByteString
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.async
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.supervisorScope
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.yield
import kotlinx.serialization.json.Json
import livekit.LivekitModels
import livekit.LivekitRtc
import livekit.org.webrtc.SessionDescription
import okhttp3.OkHttpClient
import okhttp3.Protocol
import okhttp3.Request
import okhttp3.Response
import okhttp3.WebSocketListener
import okio.ByteString
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.mockito.Mock
import org.mockito.Mockito
import org.mockito.Mockito.clearInvocations
import org.mockito.Mockito.inOrder
import org.mockito.kotlin.any
import org.mockito.kotlin.argThat
import org.mockito.kotlin.never
import org.mockito.kotlin.times
import java.io.IOException

@ExperimentalCoroutinesApi
class SignalClientTest : BaseTest() {

    lateinit var wsFactory: MockWebSocketFactory
    lateinit var client: SignalClient

    @Mock
    lateinit var listener: SignalClient.Listener

    @Mock
    lateinit var okHttpClient: OkHttpClient

    @Before
    fun setup() {
        wsFactory = MockWebSocketFactory()
        client = SignalClient(
            wsFactory,
            Json,
            okHttpClient = okHttpClient,
            ioDispatcher = coroutineRule.dispatcher,
            networkInfo = object : NetworkInfo {
                override fun getNetworkType() = NetworkType.WIFI
            },
        )
        client.listener = listener
    }

    private fun createOpenResponse(request: Request): Response {
        return Response.Builder()
            .request(request)
            .code(200)
            .protocol(Protocol.HTTP_2)
            .message("")
            .build()
    }

    /**
     * Supply the needed websocket messages to finish a join call.
     */
    private fun connectWebsocketAndJoin() {
        client.onOpen(wsFactory.ws, createOpenResponse(wsFactory.request))
        client.onMessage(wsFactory.ws, JOIN.toOkioByteString())
    }

    /**
     * Joins, then starts handling responses, as the engine does once it has applied the join.
     */
    private suspend fun TestScope.joinAndStartResponses() {
        val job = async { client.join(EXAMPLE_URL, "") }
        connectWebsocketAndJoin()
        job.await()
        client.onReadyForResponses()
    }

    @Test
    fun usesAuthToken() = runTest {
        val token = "this-is-an-auth-token"
        val job = async {
            client.join(EXAMPLE_URL, token)
        }

        connectWebsocketAndJoin()
        job.await()
        val ws = wsFactory.ws

        assertEquals("Bearer $token", ws.request().header("Authorization"))
        assertFalse(ws.request().url.query?.contains(token) ?: true)
    }

    @Test
    fun joinAndResponse() = runTest {
        val job = async {
            client.join(EXAMPLE_URL, "")
        }

        connectWebsocketAndJoin()

        val response = job.await()
        assertEquals(true, client.isConnected)
        assertEquals(response, JOIN.join)
    }

    @Test
    fun reconnect() = runTest {
        val job = async {
            client.reconnect(EXAMPLE_URL, "", "participant_sid")
        }

        client.onOpen(wsFactory.ws, createOpenResponse(wsFactory.request))
        client.onMessage(wsFactory.ws, RECONNECT.toOkioByteString())

        job.await()
        assertEquals(true, client.isConnected)
    }

    @Test
    fun joinFailure() = runTest {
        var failed = false
        val job = async {
            try {
                client.join(EXAMPLE_URL, "")
            } catch (e: Exception) {
                failed = true
            }
        }

        wsFactory.ws.cancel()
        job.await()

        assertTrue(failed)
    }

    @Test
    fun listenerNotCalledUntilOnReady() = runTest {
        val job = async {
            client.join(EXAMPLE_URL, "")
        }

        connectWebsocketAndJoin()
        client.onMessage(wsFactory.ws, OFFER.toOkioByteString())

        job.await()

        Mockito.verifyNoInteractions(listener)
    }

    @Test
    fun dropsUndecodableSignalResponse() = runTest {
        val job = async {
            client.join(EXAMPLE_URL, "")
        }
        connectWebsocketAndJoin()
        job.await()
        client.onReadyForResponses()

        // A truncated protobuf field rather than a SignalResponse.
        client.onMessage(wsFactory.ws, ByteString.of(0x0A, 0x7F))
        client.onMessage(wsFactory.ws, OFFER.toOkioByteString())

        Mockito.verify(listener)
            .onServerOffer(
                sessionDescription = argThat { type == SessionDescription.Type.OFFER && description == OFFER.offer.sdp },
                offerId = argThat { id -> id == OFFER.offer.id },
            )
    }

    @Test
    fun listenerCalledAfterOnReady() = runTest {
        val job = async {
            client.join(EXAMPLE_URL, "")
        }
        connectWebsocketAndJoin()
        client.onMessage(wsFactory.ws, OFFER.toOkioByteString())

        job.await()
        client.onReadyForResponses()
        Mockito.verify(listener)
            .onServerOffer(
                sessionDescription = argThat { type == SessionDescription.Type.OFFER && description == OFFER.offer.sdp },
                offerId = argThat { id -> id == OFFER.offer.id },
            )
    }

    /**
     * [WebSocketListener.onFailure] does not call through to
     * [WebSocketListener.onClosed]. Ensure that listener is called properly.
     */
    @Test
    fun listenerNotifiedAfterFailure() = runTest {
        val job = async {
            client.join(EXAMPLE_URL, "")
        }
        connectWebsocketAndJoin()
        job.await()

        wsFactory.ws.cancel()

        Mockito.verify(listener)
            .onClose(any(), any())
    }

    /**
     * Cold [join] handshake failure: [isConnected] is still false and this is not a reconnect attempt,
     * so the listener must not get [SignalClient.Listener.onClose] (RTCEngine uses [onError] while
     * CONNECTING). OkHttp does not call [WebSocketListener.onClosed] after [WebSocketListener.onFailure].
     */
    @Test
    fun onCloseNotInvokedWhenJoinHandshakeFailsBeforeJoinMessage() = runTest {
        supervisorScope {
            val job = async {
                client.join(EXAMPLE_URL, "")
            }
            yield()
            client.onOpen(wsFactory.ws, createOpenResponse(wsFactory.request))
            wsFactory.ws.cancel()

            runCatching { job.await() }
        }

        Mockito.verify(listener, never()).onClose(any(), any())
        Mockito.verify(listener, times(1)).onError(any())
    }

    /**
     * Mirrors [RTCEngine] soft reconnect, and then tests when the reconnect handshake fails before
     * the reconnect message is delivered (no join response yet).
     */
    @Test
    fun onCloseInvokedWhenReconnectHandshakeFailsBeforeReconnectMessage() = runTest {
        val joinJob = async {
            client.join(EXAMPLE_URL, "")
        }
        connectWebsocketAndJoin()
        joinJob.await()

        val connectedWs = wsFactory.ws
        connectedWs.cancel()
        Mockito.verify(listener).onClose(any(), any())

        supervisorScope {
            val reconnectJob = async {
                client.reconnect(EXAMPLE_URL, "", "participant_sid")
            }
            yield()
            clearInvocations(listener)

            client.onOpen(wsFactory.ws, createOpenResponse(wsFactory.request))
            wsFactory.ws.cancel()

            runCatching { reconnectJob.await() }
        }

        Mockito.verify(listener).onClose(
            argThat { reason: String -> reason.contains("cancelled") },
            any(),
        )
    }

    /**
     * When the join coroutine is cancelled, [MockWebSocket.cancel] runs and delivers [onFailure].
     * That path must not report a normal signal close to the listener (no duplicate reconnect churn).
     */
    @Test
    fun onCloseNotInvokedWhenJoinJobCancelled() = runTest {
        val job = async {
            client.join(EXAMPLE_URL, "")
        }
        yield()
        job.cancel()

        runCatching { job.await() }

        Mockito.verify(listener, never()).onClose(any(), any())
    }

    /**
     * Ensure responses that come in before [SignalClient.onReadyForResponses] are queued.
     */
    @Test
    fun queuedResponses() = runTest {
        val inOrder = inOrder(listener)
        val job = async {
            client.join(EXAMPLE_URL, "")
        }
        connectWebsocketAndJoin()
        job.await()

        client.onMessage(wsFactory.ws, OFFER.toOkioByteString())
        client.onMessage(wsFactory.ws, ROOM_UPDATE.toOkioByteString())
        client.onMessage(wsFactory.ws, ROOM_UPDATE.toOkioByteString())

        client.onReadyForResponses()

        inOrder.verify(listener).onServerOffer(
            sessionDescription = argThat { type == SessionDescription.Type.OFFER && description == OFFER.offer.sdp },
            offerId = argThat { id -> id == OFFER.offer.id },
        )
        inOrder.verify(listener, times(2)).onRoomUpdate(any())
    }

    @Test
    fun sendRequest() = runTest {
        val job = async { client.join(EXAMPLE_URL, "") }
        connectWebsocketAndJoin()
        job.await()

        client.sendMuteTrack("sid", true)

        val ws = wsFactory.ws

        assertEquals(1, ws.sentRequests.size)
        val sentRequest = LivekitRtc.SignalRequest.newBuilder()
            .mergeFrom(ws.sentRequests[0].toPBByteString())
            .build()

        assertTrue(sentRequest.hasMute())
    }

    @Test
    fun queuedRequests() = runTest {
        client.sendMuteTrack("sid", true)
        client.sendMuteTrack("sid", true)
        client.sendMuteTrack("sid", true)

        val job = async { client.join(EXAMPLE_URL, "") }
        connectWebsocketAndJoin()
        job.await()

        val ws = wsFactory.ws
        assertEquals(3, ws.sentRequests.size)
        val sentRequest = LivekitRtc.SignalRequest.newBuilder()
            .mergeFrom(ws.sentRequests[0].toPBByteString())
            .build()

        assertTrue(sentRequest.hasMute())
    }

    @Test
    fun queuedRequestsWhileReconnecting() = runTest {
        client.sendMuteTrack("sid", true)
        client.sendMuteTrack("sid", true)
        client.sendMuteTrack("sid", true)

        val job = async { client.reconnect(EXAMPLE_URL, "", "participant_sid") }
        client.onOpen(wsFactory.ws, createOpenResponse(wsFactory.request))
        client.onMessage(wsFactory.ws, RECONNECT.toOkioByteString())
        job.await()

        val ws = wsFactory.ws

        // Wait until peer connection is connected to send requests.
        assertEquals(0, ws.sentRequests.size)

        client.onPCConnected()

        assertEquals(3, ws.sentRequests.size)
        val sentRequest = LivekitRtc.SignalRequest.newBuilder()
            .mergeFrom(ws.sentRequests[0].toPBByteString())
            .build()

        assertTrue(sentRequest.hasMute())
    }

    @Test
    fun pingTest() = runTest {
        val joinResponseWithPing = with(JOIN.toBuilder()) {
            join = with(join.toBuilder()) {
                pingInterval = 10
                pingTimeout = 20
                build()
            }
            build()
        }

        val job = async {
            client.join(EXAMPLE_URL, "")
        }
        client.onOpen(wsFactory.ws, createOpenResponse(wsFactory.request))
        client.onMessage(wsFactory.ws, joinResponseWithPing.toOkioByteString())
        job.await()
        val originalWs = wsFactory.ws
        assertFalse(originalWs.isClosed)

        testScheduler.advanceTimeBy(15 * 1000)
        assertTrue(
            originalWs.sentRequests.any { requestString ->
                val sentRequest = LivekitRtc.SignalRequest.newBuilder()
                    .mergeFrom(requestString.toPBByteString())
                    .build()

                return@any sentRequest.hasPing()
            },
        )

        client.onMessage(wsFactory.ws, PONG.toOkioByteString())

        testScheduler.advanceTimeBy(10 * 1000)
        assertFalse(originalWs.isClosed)
    }

    @Test
    fun pingTimeoutTest() = runTest {
        val joinResponseWithPing = with(JOIN.toBuilder()) {
            join = with(join.toBuilder()) {
                pingInterval = 10
                pingTimeout = 20
                build()
            }
            build()
        }

        val job = async {
            client.join(EXAMPLE_URL, "")
        }
        client.onOpen(wsFactory.ws, createOpenResponse(wsFactory.request))
        client.onMessage(wsFactory.ws, joinResponseWithPing.toOkioByteString())
        job.await()
        val originalWs = wsFactory.ws
        assertFalse(originalWs.isClosed)

        testScheduler.advanceUntilIdle()

        assertTrue(originalWs.isClosed)
    }

    /**
     * Reconnect fails cleanly when server sends LEAVE as the initial response and closes WS cleanly.
     */
    @Test
    fun reconnectDoesNotHangOnLeaveStateMismatchWithCleanClose() = runTest {
        val joinJob = async { client.join(EXAMPLE_URL, "") }
        connectWebsocketAndJoin()
        joinJob.await()

        wsFactory.ws.cancel()

        supervisorScope {
            val reconnectJob = async {
                client.reconnect(EXAMPLE_URL, "", "participant_sid")
            }
            yield()

            client.onOpen(wsFactory.ws, createOpenResponse(wsFactory.request))
            val leaveResponse = with(LivekitRtc.SignalResponse.newBuilder()) {
                leave = with(LivekitRtc.LeaveRequest.newBuilder()) {
                    reason = LivekitModels.DisconnectReason.STATE_MISMATCH
                    action = LivekitRtc.LeaveRequest.Action.RECONNECT
                    build()
                }
                build()
            }
            wsFactory.receiveMessage(leaveResponse)

            wsFactory.ws.close(1000, "normal")

            val result = runCatching { reconnectJob.await() }
            assertTrue("reconnect should have failed", result.isFailure)
        }
    }

    /**
     * Reconnect fails cleanly when server sends LEAVE as the initial response and drops the connection.
     */
    @Test
    fun reconnectDoesNotHangOnLeaveStateMismatchWithFailure() = runTest {
        val joinJob = async { client.join(EXAMPLE_URL, "") }
        connectWebsocketAndJoin()
        joinJob.await()

        wsFactory.ws.cancel()

        supervisorScope {
            val reconnectJob = async {
                client.reconnect(EXAMPLE_URL, "", "participant_sid")
            }
            yield()

            client.onOpen(wsFactory.ws, createOpenResponse(wsFactory.request))
            val leaveResponse = with(LivekitRtc.SignalResponse.newBuilder()) {
                leave = with(LivekitRtc.LeaveRequest.newBuilder()) {
                    reason = LivekitModels.DisconnectReason.STATE_MISMATCH
                    action = LivekitRtc.LeaveRequest.Action.RECONNECT
                    build()
                }
                build()
            }
            wsFactory.receiveMessage(leaveResponse)

            // 5. Server drops connection (unclean close)
            wsFactory.ws.cancel()

            val result = runCatching { reconnectJob.await() }
            assertTrue("reconnect should have failed", result.isFailure)
        }
    }

    /**
     * Nothing else reads the socket: a message that cannot be handled is dropped, and the ones after
     * it are still handled.
     */
    @Test
    fun undecodableTrickleDoesNotStopResponseHandling() = runTest {
        sdkFailures.expect(RESPONSES_SITE)
        joinAndStartResponses()
        val trickleWithoutLineIndex = with(LivekitRtc.SignalResponse.newBuilder()) {
            trickle = with(LivekitRtc.TrickleRequest.newBuilder()) {
                candidateInit = "{\"candidate\":\"x\"}"
                target = LivekitRtc.SignalTarget.SUBSCRIBER
                build()
            }
            build()
        }

        client.onMessage(wsFactory.ws, trickleWithoutLineIndex.toOkioByteString())
        client.onMessage(wsFactory.ws, ROOM_UPDATE.toOkioByteString())

        Mockito.verify(listener, never()).onTrickle(any(), any())
        Mockito.verify(listener).onRoomUpdate(any())
    }

    @Test
    fun throwingListenerDoesNotStopResponseHandling() = runTest {
        sdkFailures.expect(RESPONSES_SITE)
        joinAndStartResponses()
        Mockito.doThrow(IllegalStateException("MediaStreamTrack has been disposed."))
            .`when`(listener).onServerOffer(any(), any())

        client.onMessage(wsFactory.ws, OFFER.toOkioByteString())
        client.onMessage(wsFactory.ws, ROOM_UPDATE.toOkioByteString())

        Mockito.verify(listener).onRoomUpdate(any())
    }

    @Test
    fun invalidSdpTypeDoesNotStopResponseHandling() = runTest {
        sdkFailures.expect(RESPONSES_SITE)
        joinAndStartResponses()
        val bogusOffer = with(OFFER.toBuilder()) {
            offer = offer.toBuilder().setType("bogus").build()
            build()
        }

        client.onMessage(wsFactory.ws, bogusOffer.toOkioByteString())
        client.onMessage(wsFactory.ws, ROOM_UPDATE.toOkioByteString())

        Mockito.verify(listener, never()).onServerOffer(any(), any())
        Mockito.verify(listener).onRoomUpdate(any())
    }

    /**
     * A CancellationException thrown by listener code is not the collector's own cancellation, and
     * must not end it as one: that would stop all response handling without a trace.
     */
    @Test
    fun strayCancellationExceptionDoesNotStopResponseHandling() = runTest {
        sdkFailures.expect(RESPONSES_SITE)
        joinAndStartResponses()
        Mockito.doThrow(CancellationException("stray"))
            .doNothing()
            .`when`(listener).onRoomUpdate(any())

        client.onMessage(wsFactory.ws, ROOM_UPDATE.toOkioByteString())
        client.onMessage(wsFactory.ws, ROOM_UPDATE.toOkioByteString())

        Mockito.verify(listener, times(2)).onRoomUpdate(any())
    }

    @Test
    fun closedClientHandlesNoMoreResponses() = runTest {
        joinAndStartResponses()
        val socket = wsFactory.ws

        client.close()
        client.onMessage(socket, ROOM_UPDATE.toOkioByteString())

        Mockito.verify(listener, never()).onRoomUpdate(any())
    }

    @Test
    fun failedRequestDoesNotStopTheRequestQueue() = runTest {
        sdkFailures.expect(REQUESTS_SITE)
        val job = async { client.join(EXAMPLE_URL, "") }
        connectWebsocketAndJoin()
        job.await()
        var failNext = true
        wsFactory.registerSignalRequestHandler { request ->
            if (request.hasMute() && failNext) {
                failNext = false
                throw IllegalStateException("send failed")
            }
            false
        }

        client.sendMuteTrack("sid", true)
        client.sendMuteTrack("sid", false)

        val mutes = wsFactory.ws.sentSignalRequests().filter { it.hasMute() }
        assertEquals(listOf(true, false), mutes.map { it.mute.muted })
    }

    /**
     * A caller that is already cancelled, such as a reconnect job its session's close() cancelled,
     * must leave the connection in use alone: it may belong to the next session by now.
     */
    @Test
    fun cancelledReconnectDoesNotCloseTheConnectionInUse() = runTest {
        val joinJob = async { client.join(EXAMPLE_URL, "") }
        connectWebsocketAndJoin()
        joinJob.await()
        val socket = wsFactory.ws

        val cancelled = launch {
            coroutineContext.job.cancel()
            client.reconnect(EXAMPLE_URL, "", "participant_sid")
        }
        cancelled.join()

        assertFalse("a cancelled caller closed the socket in use", socket.isClosed)
        assertTrue(client.isConnected)
        assertEquals(1, wsFactory.createdWebSocketCount)
        Mockito.verify(listener, never()).onClose(any(), any())
    }

    @Test
    fun cancelledJoinDoesNotCloseTheConnectionInUse() = runTest {
        val joinJob = async { client.join(EXAMPLE_URL, "") }
        connectWebsocketAndJoin()
        joinJob.await()
        val socket = wsFactory.ws

        val cancelled = launch {
            coroutineContext.job.cancel()
            client.join(EXAMPLE_URL, "")
        }
        cancelled.join()

        assertFalse("a cancelled caller closed the socket in use", socket.isClosed)
        assertTrue(client.isConnected)
        assertEquals(1, wsFactory.createdWebSocketCount)
    }

    @Test
    fun joinCancelledBeforeItStartsOpensNoSocket() = runTest {
        val job = launch {
            coroutineContext.job.cancel()
            client.join(EXAMPLE_URL, "")
        }
        job.join()

        assertEquals("a socket nobody can cancel would join the room", 0, wsFactory.createdWebSocketCount)
    }

    @Test
    fun cancelledJoinIsNotReportedAsAFailure() = runTest {
        val job = launch { client.join(EXAMPLE_URL, "") }
        val socket = wsFactory.ws

        job.cancelAndJoin()

        assertTrue(socket.isClosed)
        Mockito.verify(listener, never()).onError(any())
        Mockito.verify(listener, never()).onClose(any(), any())
    }

    @Test
    fun joinAfterACancelledJoinSucceeds() = runTest {
        val cancelled = launch { client.join(EXAMPLE_URL, "") }
        cancelled.cancelAndJoin()

        val job = async { client.join(EXAMPLE_URL, "") }
        connectWebsocketAndJoin()

        assertEquals(JOIN.join, job.await())
        assertEquals(true, client.isConnected)
    }

    /**
     * A failed socket is validated with a blocking HTTP call before its failure is reported.
     * A new attempt that starts during that call must not be the one that gets failed.
     */
    @Test
    fun failureOfAReplacedSocketDoesNotFailTheNextJoin() = runTest {
        val first = async { runCatching { client.join(EXAMPLE_URL, "") } }
        val firstSocket = wsFactory.ws

        var second: Deferred<LivekitRtc.JoinResponse>? = null
        Mockito.`when`(okHttpClient.newCall(any())).thenAnswer {
            second = async { client.join(EXAMPLE_URL, "") }
            throw IOException("validation unreachable")
        }

        client.onFailure(firstSocket, IOException("connection reset"), null)

        connectWebsocketAndJoin()
        assertEquals(JOIN.join, second!!.await())
        assertTrue(first.await().isFailure)
    }

    // mock data
    companion object {
        private const val RESPONSES_SITE = "SignalClient.responses"
        private const val REQUESTS_SITE = "SignalClient.requests"
    }
}
