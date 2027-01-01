// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import java.io.ByteArrayInputStream
import java.io.InputStream
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicBoolean
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test

class SharedFileTest {
    private val nzb = "<nzb/>".toByteArray()
    private val clock = ManualClock()
    private val watch = SenderWatch(clock, nowMs = clock::now)
    private val reads = InboundReads(watch = watch)

    /** Answers with [value] once [release] is counted down. */
    private class Held<T>(private val value: T) : SenderCall<T>() {
        val thread = CompletableFuture<Thread>()
        val release = CountDownLatch(1)
        val cancelled = AtomicBoolean()
        val late = CompletableFuture<T>()

        override fun answer(): T {
            thread.complete(Thread.currentThread())
            release.await()
            return value
        }

        override fun cancel() = cancelled.set(true)

        override fun late(answer: T) {
            late.complete(answer)
        }

        /** Lets the call end, and waits until its thread has. */
        fun end() {
            release.countDown()
            thread.get().join()
        }
    }

    private class Now<T>(private val value: T) : SenderCall<T>() {
        override fun answer(): T = value
    }

    private inner class FakeFile(
        private val name: String? = "a.nzb",
        private val type: SenderCall<String?> = Now(null),
        private val details: SenderCall<SharedDetails> = Now(SharedDetails(name, -1)),
        private val open: SenderCall<InputStream?> = Now(ByteArrayInputStream(nzb)),
    ) : SharedFile {
        override val lastSegment = "1"
        override val sentType: String? = null
        override fun details() = details
        override fun type() = type
        override fun open() = open
    }

    private fun share(file: SharedFile): CompletableFuture<Result<OpenItem.File?>> {
        val ended = CompletableFuture<Result<OpenItem.File?>>()
        val admission = reads.submit(asksSender = true) { ended.complete(runCatching { readShared(file, watch, ByteBudget()) }) }
        assertEquals(InboundReads.Admission.TAKEN, admission)
        return ended
    }

    /** Shares [file], whose [call] is never answered, and lets the limit pass. */
    private fun leftBehind(file: SharedFile, call: Held<*>) {
        val ended = share(file)
        val thread = call.thread.get()
        assertTrue(thread.isDaemon)
        clock.advance(SenderWatch.LIMIT_MS)
        assertTrue(ended.get().exceptionOrNull() is SenderStoppedException)
        assertTrue(call.cancelled.get())
        assertTrue(thread.isAlive)
    }

    @Test fun aTypeNeverAnsweredEndsItsShareAndTheNextIsRead() {
        val type = Held<String?>("application/x-nzb")
        leftBehind(FakeFile(type = type), type)
        val next = share(FakeFile()).get().getOrThrow()
        assertEquals("a.nzb", next?.name)
        assertArrayEquals(nzb, next?.bytes)
        assertTrue(clock.idle())
        type.end()
    }

    @Test fun detailsAndAnOpenNeverAnsweredEndTheirSharesToo() {
        val details = Held(SharedDetails("a.nzb", -1))
        leftBehind(FakeFile(details = details), details)
        val stream = ByteArrayInputStream(nzb)
        val open = Held<InputStream?>(stream)
        leftBehind(FakeFile(open = open), open)
        // A stream that comes after all is handed back to be closed.
        open.end()
        assertEquals(stream, open.late.get())
        details.end()
    }

    @Test fun aLinkIsTakenWhileAsManyAsMayBeAreLeftBehind() {
        val stuck = List(SenderWatch.MAX_STUCK) { Held<String?>(null) }
        stuck.forEach { leftBehind(FakeFile(type = it), it) }

        val link = CompletableFuture<OpenItem>()
        val admission = reads.submit(asksSender = false) { link.complete(OpenItem.Link("magnet:?xt=urn:btih:1")) }
        assertEquals(InboundReads.Admission.TAKEN, admission)
        assertEquals(OpenItem.Link("magnet:?xt=urn:btih:1"), link.get())
        assertEquals(InboundReads.Admission.SENDERS_STUCK, reads.submit(asksSender = true) { error("not run") })
        stuck.forEach { it.end() }
    }

    @Test fun noMoreIsAskedWhileAsManyAsMayBeAreLeftBehind() {
        val stuck = List(SenderWatch.MAX_STUCK) { Held<String?>(null) }
        stuck.forEach { leftBehind(FakeFile(type = it), it) }

        assertEquals(InboundReads.Admission.SENDERS_STUCK, reads.submit(asksSender = true) { error("not run") })
        // A share taken before that asks nothing either.
        val asked = object : SenderCall<String?>() {
            override fun answer(): String? = error("asked")
        }
        assertThrows(SenderStoppedException::class.java) { watch.answering(asked) }

        stuck.first().end()
        assertEquals("a.nzb", share(FakeFile()).get().getOrThrow()?.name)
        stuck.drop(1).forEach { it.end() }
    }
}
