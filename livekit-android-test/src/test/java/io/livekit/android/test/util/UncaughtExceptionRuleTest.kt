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

import io.livekit.android.test.BaseTest
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotSame
import org.junit.Assert.assertSame
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.Description
import org.junit.runners.model.Statement
import kotlin.concurrent.thread

@OptIn(ExperimentalCoroutinesApi::class)
class UncaughtExceptionRuleTest : BaseTest() {

    @Test
    fun exceptionOnAHelperThreadIsRecordedByTheInstalledRule() {
        uncaughtRule.expect(IllegalStateException::class)
        val failure = IllegalStateException("helper failed")

        thread(name = "helper") { throw failure }.join()

        assertEquals(listOf<Throwable>(failure), uncaughtRule.uncaught)
    }

    @Test
    fun exceptionEscapingACoroutineScopeIsRecordedByTheInstalledRule() {
        uncaughtRule.expect(IllegalStateException::class)
        val scope = CoroutineScope(coroutineRule.dispatcher + SupervisorJob())
        try {
            // Unconfined: the coroutine runs and fails inside launch, on the test thread.
            scope.launch { throw IllegalStateException("escaped") }

            assertEquals("escaped", uncaughtRule.uncaught.single().message)
        } finally {
            scope.cancel()
        }
    }

    @Test
    fun unexpectedUncaughtExceptionFailsTheTest() {
        val failure = IllegalStateException("boom")

        val error = assertThrows(AssertionError::class.java) {
            evaluate(UncaughtExceptionRule()) { thread { throw failure }.join() }
        }

        assertSame(failure, error.cause)
    }

    @Test
    fun testFailureIsKeptAndCarriesTheUncaughtExceptions() {
        val uncaught = IllegalStateException("boom")
        val testFailure = AssertionError("test failed")

        val error = assertThrows(AssertionError::class.java) {
            evaluate(UncaughtExceptionRule()) {
                thread { throw uncaught }.join()
                throw testFailure
            }
        }

        assertSame(testFailure, error)
        assertEquals(listOf<Throwable>(uncaught), error.suppressed.toList())
    }

    @Test
    fun expectedExceptionThatNeverCameFailsTheTest() {
        val rule = UncaughtExceptionRule()

        val error = assertThrows(AssertionError::class.java) {
            evaluate(rule) { rule.expect(IllegalStateException::class) }
        }

        assertTrue(error.message!!.contains("expected but not recorded"))
    }

    @Test
    fun expectingOneTypeDoesNotExcuseAnother() {
        val rule = UncaughtExceptionRule()
        val failure = IllegalStateException("boom")

        val error = assertThrows(AssertionError::class.java) {
            evaluate(rule) {
                rule.expect(IllegalArgumentException::class)
                thread { throw failure }.join()
            }
        }

        assertSame(failure, error.cause)
    }

    @Test
    fun replacedHandlersAreRestored() {
        val thread = Thread.currentThread()
        val defaultBefore = Thread.getDefaultUncaughtExceptionHandler()
        val ownBefore = thread.uncaughtExceptionHandler
        var defaultDuring: Thread.UncaughtExceptionHandler? = null

        evaluate(UncaughtExceptionRule()) { defaultDuring = Thread.getDefaultUncaughtExceptionHandler() }

        assertNotSame(defaultBefore, defaultDuring)
        assertSame(defaultBefore, Thread.getDefaultUncaughtExceptionHandler())
        assertSame(ownBefore, thread.uncaughtExceptionHandler)
    }

    private fun evaluate(rule: UncaughtExceptionRule, body: () -> Unit) {
        val statement = object : Statement() {
            override fun evaluate() = body()
        }
        rule.apply(statement, Description.EMPTY).evaluate()
    }
}
