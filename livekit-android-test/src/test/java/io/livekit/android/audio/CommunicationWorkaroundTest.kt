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

import androidx.test.core.app.ApplicationProvider
import io.livekit.android.test.BaseTest
import kotlinx.coroutines.ExperimentalCoroutinesApi
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import java.util.concurrent.atomic.AtomicBoolean

@OptIn(ExperimentalCoroutinesApi::class)
@RunWith(RobolectricTestRunner::class)
class CommunicationWorkaroundTest : BaseTest() {

    private fun createWorkaround() = CommunicationWorkaroundImpl(
        ApplicationProvider.getApplicationContext(),
        coroutineRule.dispatcher,
    )

    private fun CommunicationWorkaroundImpl.isPlaying(): Boolean {
        val field = CommunicationWorkaroundImpl::class.java.getDeclaredField("isAudioTrackStarted")
        field.isAccessible = true
        return (field.get(this) as AtomicBoolean).get()
    }

    @Test
    fun startsPlayingWhenStartedWithoutPlayout() {
        val workaround = createWorkaround()
        try {
            workaround.start()

            assertTrue(workaround.isPlaying())
        } finally {
            workaround.dispose()
        }
    }

    @Test
    fun disposeStopsTheCollector() {
        val workaround = createWorkaround()

        workaround.dispose()
        workaround.start()

        assertFalse("a disposed workaround still reacted to start()", workaround.isPlaying())
    }
}
