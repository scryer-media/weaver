// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import java.io.IOException
import java.io.InputStream
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test

class SenderWatchTest {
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
        val watch = SenderWatch(clock, nowMs = clock::now)
        val stream = SilentStream()
        val reads = InboundReads()
        val background = Executors.newSingleThreadExecutor()
        val ended = CompletableFuture<Throwable?>()
        assertEquals(
            InboundReads.Admission.TAKEN,
            reads.submit(asksSender = true) {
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
        assertEquals(InboundReads.Admission.TAKEN, reads.submit(asksSender = true) { next.countDown() })
        next.await()
        background.shutdown()
    }

    /** Gives [size] bytes [times] times over, each after [everyMs]. */
    private class PacedStream(
        private val clock: ManualClock,
        private val size: Int,
        private val everyMs: Long,
        private val times: Int,
    ) : InputStream() {
        var given = 0
        var closed = false

        override fun read(): Int = error("read by the chunk")

        override fun read(b: ByteArray, off: Int, len: Int): Int {
            if (given == times) return -1
            clock.advance(everyMs)
            if (closed) throw IOException("closed")
            given++
            return size
        }

        override fun close() {
            closed = true
        }
    }

    @Test fun aSenderThatKeepsToTheFloorIsReadToTheEnd() {
        // A quarter of a chunk in a quarter of the limit, for ten times the limit.
        val clock = ManualClock()
        val quarter = ByteBudget.CHUNK_BYTES / 4
        val steady = PacedStream(clock, quarter, SenderWatch.LIMIT_MS / 4, times = 40)
        val read = SenderWatch(clock, nowMs = clock::now).reading(steady, ByteBudget()::read)
        assertEquals(40 * quarter, read.size)
        assertEquals(10 * SenderWatch.LIMIT_MS, clock.now())
        assertFalse(steady.closed)
        assertTrue(clock.idle())
    }

    @Test fun aSenderOfAByteNowAndThenIsEndedByTheFloor() {
        // Never silent for the whole limit.
        val clock = ManualClock()
        val trickle = PacedStream(clock, 1, SenderWatch.LIMIT_MS - 1, times = 1_000)
        assertThrows(SenderStoppedException::class.java) {
            SenderWatch(clock, nowMs = clock::now).reading(trickle, ByteBudget()::read)
        }
        assertEquals(1, trickle.given)
        assertTrue(trickle.closed)
    }

    @Test fun aSenderAtHalfTheFloorIsEndedOnceItsGraceIsSpent() {
        val clock = ManualClock()
        val slow = PacedStream(clock, ByteBudget.CHUNK_BYTES / 4, SenderWatch.LIMIT_MS / 2, times = 1_000)
        assertThrows(SenderStoppedException::class.java) {
            SenderWatch(clock, nowMs = clock::now).reading(slow, ByteBudget()::read)
        }
        assertEquals(SenderWatch.LIMIT_MS * 3 / 2, clock.now())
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
        assertThrows(SenderStoppedException::class.java) { SenderWatch(clock, nowMs = clock::now).reading(cut, ByteBudget()::read) }
    }

    @Test fun anOrdinaryFailureKeepsItsCause() {
        val clock = ManualClock()
        val broken = object : InputStream() {
            override fun read(): Int = throw IOException("broken")
            override fun read(b: ByteArray, off: Int, len: Int): Int = read()
        }
        val error = assertThrows(IOException::class.java) { SenderWatch(clock, nowMs = clock::now).reading(broken, ByteBudget()::read) }
        assertFalse(error is SenderStoppedException)
        assertTrue(clock.idle())
    }

    @Test fun theAppsOwnTimerClosesASilentStream() {
        assertThrows(SenderStoppedException::class.java) {
            SenderWatch(limitMs = 1).reading(SilentStream(), ByteBudget()::read)
        }
    }
}
