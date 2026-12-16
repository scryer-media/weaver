// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Test

class CrashBackoffTest {
    @Test fun walksTheDelaysThenGivesUp() {
        val backoff = CrashBackoff()
        val seen = (1..5).map { backoff.onUnexpectedExit(ranHealthy = false) }
        assertEquals(listOf(1_000L, 3_000L, 10_000L, 30_000L, 60_000L), seen)
        assertNull(backoff.onUnexpectedExit(ranHealthy = false))
        assertEquals(5, backoff.attempts)
    }

    @Test fun aHealthyRunStartsAgain() {
        val backoff = CrashBackoff(listOf(5L, 7L))
        assertEquals(5L, backoff.onUnexpectedExit(false))
        assertEquals(7L, backoff.onUnexpectedExit(false))
        assertEquals(5L, backoff.onUnexpectedExit(true))
        assertEquals(7L, backoff.onUnexpectedExit(false))
        assertNull(backoff.onUnexpectedExit(false))
        backoff.reset()
        assertEquals(0, backoff.attempts)
        assertEquals(5L, backoff.onUnexpectedExit(false))
    }
}
