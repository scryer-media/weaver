// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import media.scryer.weaver.core.SaveProgress.State
import org.junit.Assert.assertEquals
import org.junit.Test

class SaveProgressTest {
    private val progress = SaveProgress()

    @Test
    fun aSaveLastsFromItsFirstPartToItsLast() {
        assertEquals(State.IDLE, progress.state)
        progress.partQueued()
        assertEquals(State.SAVING, progress.state)
        progress.partDone(last = false, failed = false)
        assertEquals("between two parts", State.SAVING, progress.state)
        progress.partQueued()
        progress.partDone(last = true, failed = false)
        assertEquals(State.IDLE, progress.state)
    }

    @Test
    fun aFailedPartEndsTheSave() {
        progress.partQueued()
        progress.partDone(last = false, failed = true)
        assertEquals(State.IDLE, progress.state)
    }

    @Test
    fun aSaveQueuedBehindAnotherKeepsItGoing() {
        progress.partQueued()
        progress.partQueued()
        progress.partDone(last = true, failed = false)
        assertEquals(State.SAVING, progress.state)
    }
}
