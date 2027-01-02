// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import java.io.FilterInputStream
import java.io.IOException
import java.io.InputStream
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ScheduledThreadPoolExecutor
import java.util.concurrent.TimeUnit

/** The app that shares a file did not answer, or stopped sending it, and is waited for no more. */
class SenderStoppedException(cause: IOException? = null) : IOException("The sender stopped", cause)

/**
 * One call another app answers. It is made on a thread that may have to be left behind with it, so
 * it holds nothing of the share but what the call needs.
 */
abstract class SenderCall<out T> {
    abstract fun answer(): T

    /** Asks the other app to give the call up, where it can be asked. */
    open fun cancel() = Unit

    /** Lets go of an [answer] that came after the call was left behind. */
    open fun late(answer: @UnsafeVariance T) = Unit
}

/**
 * Ends the wait for another app once [limitMs] pass without an answer to a call, or without a byte
 * of a stream. A stream also has to keep up with the floor of [allowedMs] in all it sent.
 */
class SenderWatch(
    private val scheduler: HiddenRelease.Scheduler = TimerThread(),
    private val limitMs: Long = LIMIT_MS,
    private val nowMs: () -> Long = { TimeUnit.NANOSECONDS.toMillis(System.nanoTime()) },
) {
    private val lock = Any()

    /** Threads left behind in a call that has not ended. */
    private var stuck = 0

    /** As many threads are left behind as may be: nothing more is asked of other apps. */
    val exhausted: Boolean get() = synchronized(lock) { stuck >= MAX_STUCK }

    /**
     * The answer to [call], made on a thread of its own. Throws [SenderStoppedException] when none
     * came in time, and leaves that thread behind, or at once when [exhausted].
     */
    fun <T> answering(call: SenderCall<T>): T {
        if (exhausted) throw SenderStoppedException()
        val asked = Asked(call)
        val cancel = scheduler.after(limitMs) { asked.leave() }
        try {
            Thread(asked, "weaver-inbound-call").apply { isDaemon = true }.start()
            return asked.answer.get().getOrThrow()
        } finally {
            cancel()
        }
    }

    private inner class Asked<T>(private val call: SenderCall<T>) : Runnable {
        val answer = CompletableFuture<Result<T>>()

        override fun run() {
            val result = runCatching { call.answer() }
            if (answer.complete(result)) return
            try {
                result.onSuccess(call::late)
            } catch (_: IOException) {
                // Nobody waits for it.
            } finally {
                synchronized(lock) { stuck-- }
            }
        }

        fun leave() {
            synchronized(lock) {
                if (!answer.complete(Result.failure(SenderStoppedException()))) return
                stuck++
            }
            call.cancel()
        }
    }

    /**
     * How long a stream may take for its first [arrived] bytes: [limitMs], and as long again for
     * every [ByteBudget.CHUNK_BYTES] of them.
     */
    private fun allowedMs(arrived: Long): Long = limitMs + arrived * limitMs / ByteBudget.CHUNK_BYTES

    /** Runs [read] on the watched [input]; throws [SenderStoppedException] if the sender stopped. */
    fun <T> reading(input: InputStream, read: (InputStream) -> T): T {
        val watched = Watched(input)
        try {
            return read(watched)
        } finally {
            watched.rest()
        }
    }

    private inner class Watched(input: InputStream) : FilterInputStream(input) {
        @Volatile private var stopped = false
        private var cancel: (() -> Unit)? = null
        private val begun = nowMs()
        private var arrived = 0L

        override fun read(): Int {
            val one = ByteArray(1)
            return if (read(one, 0, 1) < 0) -1 else one[0].toInt() and 0xff
        }

        override fun read(b: ByteArray, off: Int, len: Int): Int {
            if (cancel == null) {
                val left = allowedMs(arrived) - (nowMs() - begun)
                cancel = scheduler.after(left.coerceIn(0, limitMs)) { stop() }
            }
            val read = try {
                super.read(b, off, len)
            } catch (error: IOException) {
                throw if (stopped) SenderStoppedException(error) else error
            }
            // A stream closed under a read may also report its end: that is not the file's end.
            if (stopped) throw SenderStoppedException()
            if (read > 0) arrived += read
            if (read != 0) rest()
            return read
        }

        fun rest() {
            cancel?.invoke()
            cancel = null
        }

        private fun stop() {
            stopped = true
            try {
                // Closes the descriptor the stream was opened on with it.
                `in`.close()
            } catch (_: IOException) {
                // The read fails either way.
            }
        }
    }

    /** One thread for the closing, gone again when nothing is being read. */
    private class TimerThread : HiddenRelease.Scheduler {
        private val timer = ScheduledThreadPoolExecutor(1) { Thread(it, "weaver-inbound-watch").apply { isDaemon = true } }
            .apply {
                removeOnCancelPolicy = true
                setKeepAliveTime(IDLE_SECONDS, TimeUnit.SECONDS)
                allowCoreThreadTimeOut(true)
            }

        override fun after(delayMs: Long, task: () -> Unit): () -> Unit {
            val waiting = timer.schedule(Runnable(task), delayMs, TimeUnit.MILLISECONDS)
            return { waiting.cancel(false) }
        }
    }

    companion object {
        /** How long a sender may go without an answer or a byte. */
        const val LIMIT_MS = 15_000L

        /** Most threads left behind at one time. */
        const val MAX_STUCK = 4
        private const val IDLE_SECONDS = 30L
    }
}
