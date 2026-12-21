// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import java.io.ByteArrayInputStream
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertThrows
import org.junit.Test

class ByteBudgetTest {
    @Test fun readsWithinTheLimit() {
        val budget = ByteBudget(limit = 10)
        assertArrayEquals(ByteArray(6) { 1 }, budget.read(ByteArrayInputStream(ByteArray(6) { 1 })))
        assertArrayEquals(ByteArray(4) { 2 }, budget.read(ByteArrayInputStream(ByteArray(4) { 2 })))
        assertEquals(10L, budget.used)
    }

    @Test fun theLimitIsSharedAcrossFiles() {
        val budget = ByteBudget(limit = 10)
        budget.read(ByteArrayInputStream(ByteArray(7)))
        val error = assertThrows(TooLargeException::class.java) { budget.read(ByteArrayInputStream(ByteArray(4))) }
        assertEquals(10L, error.limit)
    }

    @Test fun stopsReadingAnEndlessStream() {
        val endless = object : java.io.InputStream() {
            override fun read(): Int = 0
            override fun read(b: ByteArray, off: Int, len: Int): Int = len
        }
        assertThrows(TooLargeException::class.java) { ByteBudget(limit = 1024 * 1024).read(endless) }
    }

    @Test fun defaultIs64MiB() {
        assertEquals(64L * 1024 * 1024, ByteBudget().limit)
    }
}
