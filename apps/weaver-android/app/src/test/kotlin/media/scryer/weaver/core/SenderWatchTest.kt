// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import java.io.ByteArrayInputStream
import java.io.IOException
import java.io.InputStream
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test

class SenderWatchTest {
    /** A clock the test moves; a task runs when the clock reaches it, unless it was cancelled. */
    private class ManualClock : HiddenRelease.Scheduler {
        private class Waiting(val due: Long, val task: () -> Unit)

        private val waiting = ArrayList<Waiting>()
        private var now = 0L
        val armed = CountDownLatch(1)

        override fun after(delayMs: Long, task: () -> Unit): () -> Unit {
            val entry = Waiting(synchronized(waiting) { now + delayMs }, task)
            synchronized(waiting) { waiting += entry }
            armed.countDown()
            return { synchronized(waiting) { waiting -= entry } }
        }

        fun advance(ms: Long) {
            val due = synchronized(waiting) {
                now += ms
                waiting.filter { it.due <= now }.also { waiting -= it.toSet() }
            }
            due.forEach { it.task() }
        }

        fun idle(): Boolean = synchronized(waiting) { waiting.isEmpty() }
    }

    /** Yields nothing until it is closed, and then fails the read waiting on it. */
    private class SilentStream : InputStream() {
        val closed = CountDownLatch(1)

        override fun read(): Int {
            closed.await()
            throw IOException("closed")
        }

        override fun read(b: ByteArray, off: Int, len: Int): Int = read()

        override fun close() = closed.countDown()
    }

    @Test fun aSilentSenderIsClosedAtTheLimitAndHoldsNothingElse() {
        val clock = ManualClock()
        val watch = SenderWatch(clock)
        val stream = SilentStream()
        val reads = InboundReads()
        val background = Executors.newSingleThreadExecutor()
        val ended = CompletableFuture<Throwable?>()
        assertTrue(
            reads.submit {
                ended.complete(runCatching { watch.reading(stream, ByteBudget()::read) }.exceptionOrNull())
            },
        )
        clock.armed.await()

        // The app's own file work runs while the share waits.
        background.submit {}.get()
        assertFalse(ended.isDone)

        clock.advance(SenderWatch.LIMIT_MS - 1)
        assertEquals(1L, stream.closed.count)
        clock.advance(1)
        assertEquals(0L, stream.closed.count)
        assertTrue(ended.get() is SenderStoppedException)

        // The next hand-over is read.
        val next = CountDownLatch(1)
        assertTrue(reads.submit { next.countDown() })
        next.await()
        background.shutdown()
    }

    @Test fun aSlowButSteadySenderIsReadToTheEnd() {
        val clock = ManualClock()
        val sent = ByteArray(20) { it.toByte() }
        val slow = object : InputStream() {
            private val bytes = ByteArrayInputStream(sent)
            override fun read(): Int = bytes.read()
            override fun read(b: ByteArray, off: Int, len: Int): Int {
                clock.advance(SenderWatch.LIMIT_MS - 1)
                return bytes.read(b, off, 1)
            }
            override fun close() = error("closed")
        }
        assertArrayEquals(sent, SenderWatch(clock).reading(slow, ByteBudget()::read))
        assertTrue(clock.idle())
    }

    @Test fun aStreamThatEndsWhenClosedIsNotTakenForAWholeFile() {
        val clock = ManualClock()
        val cut = object : InputStream() {
            override fun read(): Int = -1
            override fun read(b: ByteArray, off: Int, len: Int): Int {
                clock.advance(SenderWatch.LIMIT_MS)
                return -1
            }
        }
        assertThrows(SenderStoppedException::class.java) { SenderWatch(clock).reading(cut, ByteBudget()::read) }
    }

    @Test fun anOrdinaryFailureKeepsItsCause() {
        val clock = ManualClock()
        val broken = object : InputStream() {
            override fun read(): Int = throw IOException("broken")
            override fun read(b: ByteArray, off: Int, len: Int): Int = read()
        }
        val error = assertThrows(IOException::class.java) { SenderWatch(clock).reading(broken, ByteBudget()::read) }
        assertFalse(error is SenderStoppedException)
        assertTrue(clock.idle())
    }

    @Test fun theAppsOwnTimerClosesASilentStream() {
        assertThrows(SenderStoppedException::class.java) {
            SenderWatch(limitMs = 1).reading(SilentStream(), ByteBudget()::read)
        }
    }
}
