// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import java.io.FilterInputStream
import java.io.IOException
import java.io.InputStream
import java.util.concurrent.ScheduledThreadPoolExecutor
import java.util.concurrent.TimeUnit

/** The app that shares a file stopped sending it, and the stream was closed. */
class SenderStoppedException(cause: IOException? = null) : IOException("The sender stopped", cause)

/**
 * Closes a stream another app feeds once [limitMs] pass without a byte from it, which ends the read
 * waiting there. Every read that returns bytes gives the sender the whole time again.
 */
class SenderWatch(
    private val scheduler: HiddenRelease.Scheduler = TimerThread(),
    private val limitMs: Long = LIMIT_MS,
) {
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

        override fun read(): Int {
            val one = ByteArray(1)
            return if (read(one, 0, 1) < 0) -1 else one[0].toInt() and 0xff
        }

        override fun read(b: ByteArray, off: Int, len: Int): Int {
            if (cancel == null) cancel = scheduler.after(limitMs) { stop() }
            val read = try {
                super.read(b, off, len)
            } catch (error: IOException) {
                throw if (stopped) SenderStoppedException(error) else error
            }
            // A stream closed under a read may also report its end: that is not the file's end.
            if (stopped) throw SenderStoppedException()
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
        /** How long a sender may go without a byte. */
        const val LIMIT_MS = 15_000L
        private const val IDLE_SECONDS = 30L
    }
}
