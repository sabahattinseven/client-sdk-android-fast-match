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

import org.junit.rules.TestRule
import org.junit.runner.Description
import org.junit.runners.model.Statement
import java.util.Collections
import kotlin.reflect.KClass

/**
 * Fails a test when an exception reaches an uncaught-exception handler while it runs, on any thread.
 *
 * kotlinx-coroutines-test 1.6.4 collects nothing by itself: an exception that escapes an SDK
 * coroutine scope goes to the handler of the thread it failed on, is printed, and the test passes.
 * This rule records those exceptions through the default handler, which every thread without a
 * handler of its own ends up in (JUnit's "Time-limited test" thread, which runs the test body under
 * a `Timeout` rule, is one), and through the handler of the thread that runs the rule. Both are
 * restored afterwards.
 *
 * Install it as the outermost rule so that other rules and `@After` methods run inside it. A test
 * that expects an exception to go uncaught declares it with [expect].
 */
class UncaughtExceptionRule : TestRule {

    private class Record(val threadName: String, val exception: Throwable)

    private class Expectation(val type: KClass<out Throwable>, val count: Int)

    private val records: MutableList<Record> = Collections.synchronizedList(mutableListOf())
    private val expectations: MutableList<Expectation> = Collections.synchronizedList(mutableListOf())

    /**
     * The exceptions that went uncaught so far in the running test, oldest first.
     */
    val uncaught: List<Throwable>
        get() = synchronized(records) { records.map { it.exception } }

    /**
     * Declares that exactly [count] uncaught exceptions of [type] (or of a subtype) belong to the
     * test's outcome. The test then fails when fewer of them are recorded, or when anything else is.
     */
    fun expect(type: KClass<out Throwable>, count: Int = 1) {
        expectations.add(Expectation(type, count))
    }

    override fun apply(base: Statement, description: Description): Statement = object : Statement() {
        override fun evaluate() {
            val recorder = Thread.UncaughtExceptionHandler { thread, e -> record(thread, e) }
            val previousDefault = Thread.getDefaultUncaughtExceptionHandler()
            val thread = Thread.currentThread()
            // A thread without a handler of its own reports its ThreadGroup as its handler.
            val previousOwn = thread.uncaughtExceptionHandler.takeUnless { it === thread.threadGroup }
            Thread.setDefaultUncaughtExceptionHandler(recorder)
            thread.uncaughtExceptionHandler = recorder
            val failure = try {
                base.evaluate()
                null
            } catch (e: Throwable) {
                e
            } finally {
                Thread.setDefaultUncaughtExceptionHandler(previousDefault)
                thread.uncaughtExceptionHandler = previousOwn
            }
            verify(failure)
        }
    }

    private fun record(thread: Thread, exception: Throwable) {
        records.add(Record(thread.name, exception))
        System.err.println("UncaughtExceptionRule: uncaught exception in thread \"${thread.name}\"")
        exception.printStackTrace()
    }

    private fun verify(testFailure: Throwable?) {
        val recorded = synchronized(records) { records.toList().also { records.clear() } }
        val expected = synchronized(expectations) { expectations.toList().also { expectations.clear() } }
        val remaining = expected.map { it.count }.toMutableList()
        val unexpected = recorded.filter { record ->
            val index = expected.indices.firstOrNull { remaining[it] > 0 && expected[it].type.isInstance(record.exception) }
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
            .map { "${remaining[it]} x ${expected[it].type.qualifiedName}" }
        if (unexpected.isEmpty() && missing.isEmpty()) {
            return
        }
        val problems = mutableListOf<String>()
        if (unexpected.isNotEmpty()) {
            problems += "uncaught: " + unexpected.joinToString { "${it.exception} in thread \"${it.threadName}\"" }
        }
        if (missing.isNotEmpty()) {
            problems += "expected but not recorded: " + missing.joinToString()
        }
        val error = AssertionError(problems.joinToString("; "), unexpected.firstOrNull()?.exception)
        unexpected.drop(1).forEach { error.addSuppressed(it.exception) }
        throw error
    }
}
