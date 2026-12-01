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

package io.livekit.android.audio

import io.livekit.android.test.MockE2ETest
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.job
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

@OptIn(ExperimentalCoroutinesApi::class)
class PreconnectAudioMockE2ETest : MockE2ETest() {

    /**
     * Connect cancels the prerecording when the microphone could not be published. Nothing is left
     * to send then, and the buffer's work must stop with it.
     */
    @Test
    fun cancellingThePrerecordingStopsItsWork() = runTest {
        val roomScope = CoroutineScope(coroutineRule.dispatcher + SupervisorJob())
        try {
            val cancelPrerecording = room.startPreconnectAudioJob(roomScope = roomScope)
            val jobs = roomScope.coroutineContext.job.children.toList()
            assertEquals(2, jobs.size)
            assertTrue(room.isPrerecording)

            cancelPrerecording()

            assertTrue("the prerecording's jobs kept running", jobs.all { it.isCancelled })
            assertFalse(room.isPrerecording)
        } finally {
            roomScope.cancel()
        }
    }
}
