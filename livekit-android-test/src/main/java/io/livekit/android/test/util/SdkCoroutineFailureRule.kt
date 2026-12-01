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
import org.junit.rules.TestRule
import org.junit.runner.Description
import org.junit.runners.model.Statement
import java.util.Collections

/**
 * Fails a test when an SDK coroutine failed, or SDK code dropped work it could not do, while it ran.
 *
 * The SDK contains such failures instead of crashing the app: its scopes have exception handlers
 * (`sdkCoroutineScope`), and its long-lived loops drop what they cannot handle
 * (`reportContainedFailure`). Either way the failure is only logged, which no test notices. This
 * rule listens on [UnhandledCoroutineExceptions] for the duration of the test, and fails the test
 * unless every recorded failure was declared with [expect].
 *
 * A failure is recorded under the name of the scope it escaped (for example `"RTCEngine"`), or of
 * the site that contained it (for example `"SignalClient.responses"`).
 *
 * Install it right inside `UncaughtExceptionRule`, so that other rules and `@After` methods run
 * inside it. A report from a helper thread that outlives the test is not attributed to it: join
 * helper threads before the test ends.
 */
class SdkCoroutineFailureRule : TestRule {

    private class Record(val site: String, val exception: Throwable)

    private class Expectation(val site: String, val count: Int)

    private val records: MutableList<Record> = Collections.synchronizedList(mutableListOf())
    private val expectations: MutableList<Expectation> = Collections.synchronizedList(mutableListOf())

    /**
     * The failures recorded so far in the running test, oldest first, each with the name of its scope
     * or site.
     */
    val failures: List<Pair<String, Throwable>>
        get() = synchronized(records) { records.map { it.site to it.exception } }

    /**
     * Declares that exactly [count] failures recorded under [site] belong to the test's outcome. The
     * test then fails when fewer of them are recorded, or when anything else is.
     */
    fun expect(site: String, count: Int = 1) {
        expectations.add(Expectation(site, count))
    }

    override fun apply(base: Statement, description: Description): Statement = object : Statement() {
        override fun evaluate() {
            val previous = UnhandledCoroutineExceptions.listener
            UnhandledCoroutineExceptions.listener = { site, exception -> records.add(Record(site, exception)) }
            val failure = try {
                base.evaluate()
                null
            } catch (e: Throwable) {
                e
            } finally {
                UnhandledCoroutineExceptions.listener = previous
            }
            verify(failure)
        }
    }

    private fun verify(testFailure: Throwable?) {
        val recorded = synchronized(records) { records.toList().also { records.clear() } }
        val expected = synchronized(expectations) { expectations.toList().also { expectations.clear() } }
        val remaining = expected.map { it.count }.toMutableList()
        val unexpected = recorded.filter { record ->
            val index = expected.indices.firstOrNull { remaining[it] > 0 && expected[it].site == record.site }
            if (index != null) {
                remaining[index]--
            }
            index == null
        }
        if (testFailure != null) {
            unexpected.forEach { testFailure.addSuppressed(it.exception) }
            throw testFailure
        }
        val missing = expected.indices
            .filter { remaining[it] > 0 }
            .map { "${remaining[it]} x \"${expected[it].site}\"" }
        if (unexpected.isEmpty() && missing.isEmpty()) {
            return
        }
        val problems = mutableListOf<String>()
        if (unexpected.isNotEmpty()) {
            problems += "SDK failures: " + unexpected.joinToString { "\"${it.site}\": ${it.exception}" }
        }
        if (missing.isNotEmpty()) {
            problems += "expected but not recorded: " + missing.joinToString()
        }
        val error = AssertionError(problems.joinToString("; "), unexpected.firstOrNull()?.exception)
        unexpected.drop(1).forEach { error.addSuppressed(it.exception) }
        throw error
    }
}
