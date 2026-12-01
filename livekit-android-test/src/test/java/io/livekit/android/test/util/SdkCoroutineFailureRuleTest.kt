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

import io.livekit.android.coroutines.UnhandledCoroutineExceptions
import io.livekit.android.test.BaseTest
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotSame
import org.junit.Assert.assertSame
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.Description
import org.junit.runners.model.Statement
import kotlin.concurrent.thread

class SdkCoroutineFailureRuleTest : BaseTest() {

    @Test
    fun failureReportedOnAHelperThreadIsRecordedByTheInstalledRule() {
        sdkFailures.expect("site")
        val failure = IllegalStateException("dropped")

        thread(name = "helper") { UnhandledCoroutineExceptions.report("site", failure) }.join()

        assertEquals(listOf("site" to failure), sdkFailures.failures)
    }

    @Test
    fun unexpectedFailureFailsTheTest() {
        val failure = IllegalStateException("boom")

        val error = assertThrows(AssertionError::class.java) {
            evaluate(SdkCoroutineFailureRule()) { UnhandledCoroutineExceptions.report("site", failure) }
        }

        assertSame(failure, error.cause)
    }

    @Test
    fun testFailureIsKeptAndCarriesTheFailures() {
        val failure = IllegalStateException("boom")
        val testFailure = AssertionError("test failed")

        val error = assertThrows(AssertionError::class.java) {
            evaluate(SdkCoroutineFailureRule()) {
                UnhandledCoroutineExceptions.report("site", failure)
                throw testFailure
            }
        }

        assertSame(testFailure, error)
        assertEquals(listOf<Throwable>(failure), error.suppressed.toList())
    }

    @Test
    fun expectedFailureThatNeverCameFailsTheTest() {
        val rule = SdkCoroutineFailureRule()

        val error = assertThrows(AssertionError::class.java) {
            evaluate(rule) { rule.expect("site") }
        }

        assertTrue(error.message!!.contains("expected but not recorded"))
    }

    @Test
    fun expectingOneSiteDoesNotExcuseAnother() {
        val rule = SdkCoroutineFailureRule()
        val failure = IllegalStateException("boom")

        val error = assertThrows(AssertionError::class.java) {
            evaluate(rule) {
                rule.expect("other site")
                UnhandledCoroutineExceptions.report("site", failure)
            }
        }

        assertSame(failure, error.cause)
    }

    @Test
    fun previousListenerIsRestored() {
        val before = UnhandledCoroutineExceptions.listener
        var during: Any? = null

        evaluate(SdkCoroutineFailureRule()) { during = UnhandledCoroutineExceptions.listener }

        assertNotSame(before, during)
        assertSame(before, UnhandledCoroutineExceptions.listener)
    }

    private fun evaluate(rule: SdkCoroutineFailureRule, body: () -> Unit) {
        val statement = object : Statement() {
            override fun evaluate() = body()
        }
        rule.apply(statement, Description.EMPTY).evaluate()
    }
}
