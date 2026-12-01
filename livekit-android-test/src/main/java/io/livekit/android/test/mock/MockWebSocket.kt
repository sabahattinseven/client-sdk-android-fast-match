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

package io.livekit.android.test.mock

import io.livekit.android.test.util.toSignalRequest
import livekit.LivekitRtc
import okhttp3.Request
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import okio.ByteString
import okio.IOException
import java.util.Collections

class MockWebSocket(
    private val request: Request,
    private val listener: WebSocketListener,
    private val onSend: ((ByteString) -> Unit)?,
) : WebSocket {

    @Volatile
    var isClosed = false
        private set

    private val mutableSentRequests: MutableList<ByteString> = Collections.synchronizedList(mutableListOf())
    val sentRequests: List<ByteString>
        get() = mutableSentRequests

    /**
     * The requests sent through this socket so far, decoded, oldest first.
     */
    fun sentSignalRequests(): List<LivekitRtc.SignalRequest> {
        val sent = synchronized(mutableSentRequests) { mutableSentRequests.toList() }
        return sent.map { it.toSignalRequest() }
    }

    override fun cancel() {
        if (isClosed) {
            return
        }
        isClosed = true
        listener.onFailure(this, IOException("cancelled"), null)
    }

    override fun close(code: Int, reason: String?): Boolean {
        val willClose = !isClosed
        if (!willClose) {
            return false
        }
        isClosed = true
        listener.onClosing(this, code, reason ?: "")
        listener.onClosed(this, code, reason ?: "")
        return true
    }

    override fun queueSize(): Long = 0

    override fun request(): Request = request

    override fun send(text: String): Boolean = !isClosed

    override fun send(bytes: ByteString): Boolean {
        if (isClosed) {
            return false
        }
        mutableSentRequests.add(bytes)
        onSend?.invoke(bytes)
        return !isClosed
    }

    fun clearRequests() {
        mutableSentRequests.clear()
    }
}
