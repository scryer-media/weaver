// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class PendingOpensTest {
    private fun file(size: Int) = OpenItem.File("a.nzb", ByteArray(size))

    @Test fun theBytesAreBoundedOverEveryHandOver() {
        val pending = PendingOpens(maxItems = 10, maxBytes = 10)
        assertTrue(pending.add(listOf(file(6))))
        // Kept whole or not at all.
        assertFalse(pending.add(listOf(file(3), file(2))))
        assertTrue(pending.add(listOf(file(4))))
        assertEquals(2, pending.takeAll().size)
        assertTrue(pending.isEmpty)
        // Taking them gives the room back.
        assertTrue(pending.add(listOf(file(10))))
    }

    @Test fun theCountIsBoundedOverEveryHandOver() {
        val pending = PendingOpens(maxItems = 2, maxBytes = 10)
        assertTrue(pending.add(listOf(OpenItem.Link("magnet:?a"), file(1))))
        assertFalse(pending.add(listOf(OpenItem.Link("magnet:?b"))))
        assertEquals(2, pending.takeAll().size)
        assertTrue(pending.add(listOf(OpenItem.Link("magnet:?b"))))
    }

    @Test fun oneFullHandOverFits() {
        val links = List(Bridge.MAX_OPEN_ITEMS) { OpenItem.Link("magnet:?$it") }
        assertTrue(PendingOpens().add(links))
        assertTrue(PendingOpens().add(listOf(file(ByteBudget.DEFAULT_LIMIT.toInt()))))
    }
}
