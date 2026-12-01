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

package io.livekit.android.coroutines

import androidx.annotation.VisibleForTesting
import io.livekit.android.util.CloseableCoroutineScope
import io.livekit.android.util.LKLog
import io.livekit.android.util.LoggingLevel
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlin.coroutines.CoroutineContext

/**
 * Creates the [CoroutineExceptionHandler] for an SDK-owned scope: an exception that escapes one of
 * the scope's root coroutines is logged instead of reaching the thread's uncaught exception handler,
 * which would end the host process.
 *
 * What a handler covers, and what it does not:
 * - Root coroutines only: those started directly on the scope with `launch`, and `stateIn`,
 *   `shareIn` and `launchIn`. A failing child is reported once, through its root. A handler in a
 *   child's own context is ignored.
 * - `async` never reaches it: the exception stays in the `Deferred` for `await()`, and a failed
 *   `async` that nobody awaits is silent.
 * - A failed root is not restarted. A long-lived loop, such as a message collector, needs its own
 *   per-item containment ([reportContainedFailure]), or it stops silently at its first failure.
 * - Native crashes are not exceptions. Only the RTC threading and teardown rules prevent those.
 *
 * An [OutOfMemoryError] goes on to the thread's uncaught exception handler unchanged. Any other
 * exception goes to [onFailure] first, then to [UnhandledCoroutineExceptions], and is then logged at
 * ERROR, with a message that starts with "Unhandled exception in SDK coroutine". A logger that
 * throws is ignored, so app logging can neither crash the app from here nor keep [onFailure] from
 * running.
 *
 * @param scopeName names the scope in logs and reports, and in the log message of a coroutine
 * without a [CoroutineName].
 * @param onFailure runs on the failed coroutine's thread before that coroutine has completed. It
 * must return promptly: no blocking, no locks, and no waiting for the failed coroutine, which cannot
 * complete until it returns. Hand real work to another coroutine. What it throws is reported and
 * logged.
 */
internal fun sdkCoroutineExceptionHandler(
    scopeName: String,
    onFailure: ((context: CoroutineContext, exception: Throwable) -> Unit)? = null,
): CoroutineExceptionHandler = CoroutineExceptionHandler { context, exception ->
    if (exception is OutOfMemoryError) {
        val thread = Thread.currentThread()
        thread.uncaughtExceptionHandler?.uncaughtException(thread, exception)
        return@CoroutineExceptionHandler
    }
    if (onFailure != null) {
        try {
            onFailure(context, exception)
        } catch (t: Throwable) {
            reportContainedFailure("$scopeName.onFailure", t) { "The failure callback of $scopeName threw." }
        }
    }
    UnhandledCoroutineExceptions.report(scopeName, exception)
    val coroutineName = context[CoroutineName]?.name ?: scopeName
    logError(exception) { "Unhandled exception in SDK coroutine $coroutineName" }
}

/**
 * A scope for SDK-owned work: a supervisor [job], so that one failed coroutine leaves the others
 * running, and [sdkCoroutineExceptionHandler], so that none of them can end the host process.
 *
 * @param job must be a [SupervisorJob]. With a plain Job the first failure cancels the scope, and
 * every later coroutine on it is dropped.
 * @see sdkCoroutineExceptionHandler for [name] and [onFailure].
 */
internal fun sdkCoroutineScope(
    name: String,
    dispatcher: CoroutineDispatcher,
    job: Job = SupervisorJob(),
    onFailure: ((context: CoroutineContext, exception: Throwable) -> Unit)? = null,
): CoroutineScope = CoroutineScope(job + dispatcher + sdkCoroutineExceptionHandler(name, onFailure))

/**
 * [sdkCoroutineScope] as a [CloseableCoroutineScope].
 */
internal fun closeableSdkCoroutineScope(
    name: String,
    dispatcher: CoroutineDispatcher,
    job: Job = SupervisorJob(),
    onFailure: ((context: CoroutineContext, exception: Throwable) -> Unit)? = null,
): CloseableCoroutineScope =
    CloseableCoroutineScope(job + dispatcher + sdkCoroutineExceptionHandler(name, onFailure))

/**
 * Records a failure that SDK code contained instead of letting it end a coroutine or a thread (for
 * example a signal message that could not be handled and was dropped): reports it to
 * [UnhandledCoroutineExceptions] under [site], and logs [message] at ERROR. Never throws, also not
 * when the app's logger does.
 */
internal fun reportContainedFailure(site: String, exception: Throwable, message: () -> String) {
    UnhandledCoroutineExceptions.report(site, exception)
    logError(exception, message)
}

/**
 * Receives every failure the SDK contained instead of letting it end the host process: exceptions
 * that escaped an SDK scope ([sdkCoroutineExceptionHandler]), reported under the scope's name, and
 * failures contained where they happened ([reportContainedFailure]), reported under their site.
 *
 * Production code never sets [listener]. Tests use it to fail on, or assert, these failures, which
 * are otherwise only logged.
 */
internal object UnhandledCoroutineExceptions {
    @VisibleForTesting
    @Volatile
    var listener: ((site: String, exception: Throwable) -> Unit)? = null

    fun report(site: String, exception: Throwable) {
        val current = listener ?: return
        try {
            current(site, exception)
        } catch (t: Throwable) {
            logError(t) { "The listener for unhandled exceptions threw." }
        }
    }
}

/**
 * Logs [message] at [level] like [LKLog.log], but never throws, also not when the app's logger does:
 * for code that must not fail, such as a teardown.
 */
internal inline fun logQuietly(level: LoggingLevel, exception: Throwable? = null, crossinline message: () -> String) {
    try {
        LKLog.log(level, exception, message)
    } catch (ignored: Throwable) {
        // The app's logger failed; there is nowhere left to report to.
    }
}

private inline fun logError(exception: Throwable, crossinline message: () -> String) =
    logQuietly(LoggingLevel.ERROR, exception, message)
