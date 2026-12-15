// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test

class NoticeGateTest {
    @Test
    fun sameNoticeIsNotPostedAgain() {
        val gate = NoticeGate(10_000)
        assertTrue(gate.shouldPost("running|1", "1 MB/s", 0))
        assertFalse(gate.shouldPost("running|1", "1 MB/s", 60_000))
    }

    @Test
    fun speedOnlyChangesAreRateLimited() {
        val gate = NoticeGate(10_000)
        assertTrue(gate.shouldPost("running|1", "1 MB/s", 0))
        assertFalse(gate.shouldPost("running|1", "2 MB/s", 2_000))
        assertFalse(gate.shouldPost("running|1", "3 MB/s", 9_999))
        assertTrue(gate.shouldPost("running|1", "4 MB/s", 10_000))
    }

    @Test
    fun aHeldChangeIsDueWhenTheIntervalEnds() {
        val gate = NoticeGate(10_000)
        assertTrue(gate.shouldPost("running|1", "1 MB/s", 0))
        assertFalse(gate.shouldPost("running|1", "0 B/s", 2_000))
        assertEquals(8_000L, gate.heldForMs("0 B/s", 2_000))
        assertTrue(gate.shouldPost("running|1", "0 B/s", 10_000))
        assertNull(gate.heldForMs("0 B/s", 10_000))
    }

    @Test
    fun stateChangesPostAtOnce() {
        val gate = NoticeGate(10_000)
        assertTrue(gate.shouldPost("running|1", "1 MB/s", 0))
        assertTrue(gate.shouldPost("running|0", "Idle", 1))
        assertTrue(gate.shouldPost("stopping|-1", "Stopping", 2))
    }

    @Test
    fun recordedForegroundNoticeIsNotRepostedAndResetForgetsIt() {
        val gate = NoticeGate(10_000)
        gate.record("starting|-1", "Starting", 0)
        assertFalse(gate.shouldPost("starting|-1", "Starting", 1))
        gate.reset()
        assertTrue(gate.shouldPost("starting|-1", "Starting", 2))
    }
}
