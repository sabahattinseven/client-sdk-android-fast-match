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

package io.livekit.android.webrtc.peerconnection

import io.livekit.android.test.BaseTest
import io.livekit.android.test.mock.MockRTCThreadToken
import org.junit.Assert.assertNull
import org.junit.Assert.assertSame
import org.junit.Test
import kotlin.concurrent.thread

class RTCThreadUtilsTest : BaseTest() {

    /**
     * Nobody waits for a fire-and-forget task, so its failure used to vanish with the discarded
     * Future.
     */
    @Test
    fun failedFireAndForgetTaskIsReported() {
        sdkFailures.expect(RTC_TASK_SITE)
        val failure = IllegalStateException("task failed")

        executeOnRTCThread(MockRTCThreadToken()) { throw failure }

        assertSame(failure, sdkFailures.failures.single().second)
    }

    /**
     * On the RTC thread the task runs inline, where its failure used to reach the caller instead.
     */
    @Test
    fun failedTaskRunInlineOnTheRTCThreadDoesNotReachTheCaller() {
        sdkFailures.expect(RTC_TASK_SITE)
        val failure = IllegalStateException("task failed")
        var escaped: Throwable? = null

        thread(name = "${RTC_EXECUTOR_THREADNAME_PREFIX}_test") {
            try {
                executeOnRTCThread(MockRTCThreadToken()) { throw failure }
            } catch (e: Throwable) {
                escaped = e
            }
        }.join()

        assertNull(escaped)
        assertSame(failure, sdkFailures.failures.single().second)
    }

    private companion object {
        const val RTC_TASK_SITE = "RTCThread"
    }
}
