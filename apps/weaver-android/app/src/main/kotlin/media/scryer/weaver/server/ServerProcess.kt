// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.server

import java.io.IOException
import java.io.InputStream
import java.io.OutputStream
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import media.scryer.weaver.core.HostChannel
import media.scryer.weaver.core.HostMessage
import media.scryer.weaver.core.LineReader

/**
 * One running server process and the threads that talk to it.
 *
 * Stdout carries channel lines and log text, stderr only log text. Stdin
 * takes one JSON line per message from a queue, so a caller never blocks on
 * the pipe. Callbacks run on the reader threads; the owner moves them to its
 * own thread.
 */
class ServerProcess(
    private val process: Process,
    private val expectedHost: String,
    private val events: Events,
) {
    interface Events {
        fun onMessage(message: HostMessage)
        fun onLog(line: String)
        /** Called once, after the process has exited and its output is drained. */
        fun onExit(status: Int)
    }

    private val outbox = LinkedBlockingQueue<Outgoing>()
    @Volatile private var closed = false

    private sealed interface Outgoing {
        data class Line(val text: String) : Outgoing
        data object Close : Outgoing
    }

    fun start() {
        val readers = listOf(
            thread("weaver-stdout") { readOutput(process.inputStream, channel = true) },
            thread("weaver-stderr") { readOutput(process.errorStream, channel = false) },
        )
        thread("weaver-stdin") { writeInput(process.outputStream) }
        thread("weaver-wait") {
            val status = waitUninterruptibly()
            outbox.put(Outgoing.Close)
            // Deliver the last lines before the exit. A program the server
            // started may still hold the pipes open, so the wait is bounded.
            for (reader in readers) joinUninterruptibly(reader, DRAIN_MS)
            events.onExit(status)
        }
    }

    /** Queues one line for the server's stdin. Dropped once the process is closing. */
    fun send(line: String) {
        if (!closed) outbox.put(Outgoing.Line(line))
    }

    /**
     * SIGTERM, then a bounded wait for the graceful exit, then SIGKILL.
     * Runs on the caller's thread, which must not be the main thread.
     */
    fun terminate(graceMs: Long) {
        closed = true
        process.destroy()
        val exited = try {
            process.waitFor(graceMs, TimeUnit.MILLISECONDS)
        } catch (_: InterruptedException) {
            Thread.currentThread().interrupt()
            false
        }
        if (!exited) process.destroyForcibly()
    }

    private fun readOutput(stream: InputStream, channel: Boolean) {
        try {
            val reader = LineReader(stream, HostChannel.MAX_LINE_BYTES)
            while (true) {
                val line = reader.next() ?: break
                if (line.overlong) continue
                val message = if (channel) HostChannel.parse(line.text, expectedHost) else null
                when {
                    message != null -> events.onMessage(message)
                    line.text.startsWith(HostChannel.PREFIX) -> Unit
                    else -> events.onLog(line.text)
                }
            }
        } catch (_: IOException) {
            // The stream closes when the process is destroyed.
        }
    }

    private fun writeInput(stream: OutputStream) {
        try {
            stream.use { out ->
                while (true) {
                    val next = outbox.take()
                    if (next !is Outgoing.Line) break
                    out.write((next.text + "\n").toByteArray(Charsets.UTF_8))
                    out.flush()
                }
            }
        } catch (_: IOException) {
            // The server closed its stdin or exited.
        } catch (_: InterruptedException) {
            Thread.currentThread().interrupt()
        }
    }

    private fun waitUninterruptibly(): Int {
        while (true) {
            try {
                return process.waitFor()
            } catch (_: InterruptedException) {
                // Keep waiting: the exit status is the only way this thread ends.
            }
        }
    }

    private fun joinUninterruptibly(thread: Thread, timeoutMs: Long) {
        val until = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs)
        while (thread.isAlive) {
            val left = TimeUnit.NANOSECONDS.toMillis(until - System.nanoTime())
            if (left <= 0) return
            try {
                thread.join(left)
            } catch (_: InterruptedException) {
                // Keep waiting within the bound.
            }
        }
    }

    private fun thread(name: String, body: () -> Unit): Thread =
        Thread(body, name).apply {
            isDaemon = true
            start()
        }

    private companion object {
        const val DRAIN_MS = 5_000L
    }
}
