// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import android.content.ComponentCallbacks2
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

@Suppress("DEPRECATION")
class HiddenReleaseTest {
    private class Task(val delayMs: Long, val run: () -> Unit)

    private val tasks = mutableListOf<Task>()
    private var busy = false
    private var releases = 0
    private val release = HiddenRelease(
        delayMs = 60_000,
        scheduler = { delayMs, run ->
            val task = Task(delayMs, run)
            tasks += task
            { tasks -= task }
        },
        busy = { busy },
        release = { releases++ },
    )

    private fun timePasses() = tasks.toList().forEach { it.run() }

    @Test
    fun aPageHiddenForTheWholeDelayIsReleasedOnce() {
        release.hidden()
        assertEquals(listOf(60_000L), tasks.map { it.delayMs })
        assertEquals(0, releases)
        timePasses()
        assertEquals(1, releases)
        assertTrue(release.released)
        release.trim(ComponentCallbacks2.TRIM_MEMORY_COMPLETE)
        assertEquals(1, releases)
    }

    @Test
    fun aReturnBeforeTheDelayCancelsAndTheNextHideWaitsInFull() {
        release.hidden()
        release.shown()
        assertTrue(tasks.isEmpty())
        release.hidden()
        assertEquals(listOf(60_000L), tasks.map { it.delayMs })
        assertEquals(0, releases)
    }

    @Test
    fun memoryPressureWhileHiddenReleasesAtOnce() {
        val pressure = listOf(
            ComponentCallbacks2.TRIM_MEMORY_RUNNING_LOW,
            ComponentCallbacks2.TRIM_MEMORY_RUNNING_CRITICAL,
            ComponentCallbacks2.TRIM_MEMORY_BACKGROUND,
            ComponentCallbacks2.TRIM_MEMORY_MODERATE,
            ComponentCallbacks2.TRIM_MEMORY_COMPLETE,
        )
        for ((count, level) in pressure.withIndex()) {
            release.hidden()
            release.trim(level)
            assertEquals(count + 1, releases)
            assertTrue(tasks.isEmpty())
            release.shown()
            assertFalse(release.released)
        }
    }

    @Test
    fun mildPressureAndTheHideItselfReleaseNothing() {
        release.hidden()
        release.trim(ComponentCallbacks2.TRIM_MEMORY_UI_HIDDEN)
        release.trim(ComponentCallbacks2.TRIM_MEMORY_RUNNING_MODERATE)
        assertEquals(0, releases)
        assertEquals(1, tasks.size)
    }

    @Test
    fun aShownPageIsNeverReleased() {
        release.trim(ComponentCallbacks2.TRIM_MEMORY_RUNNING_CRITICAL)
        release.hidden()
        release.shown()
        release.trim(ComponentCallbacks2.TRIM_MEMORY_RUNNING_CRITICAL)
        release.workEnded()
        assertEquals(0, releases)
    }

    @Test
    fun workHoldsTheReleaseUntilItEnds() {
        busy = true
        release.hidden()
        timePasses()
        release.trim(ComponentCallbacks2.TRIM_MEMORY_COMPLETE)
        assertEquals(0, releases)
        assertFalse(release.released)
        busy = false
        release.workEnded()
        assertEquals(1, releases)
    }

    @Test
    fun workThatEndsBeforeTheDelayDoesNotReleaseEarly() {
        busy = true
        release.hidden()
        busy = false
        release.workEnded()
        assertEquals(0, releases)
        timePasses()
        assertEquals(1, releases)
    }

    @Test
    fun aReturnWhileWorkHoldsTheReleaseForgetsIt() {
        busy = true
        release.hidden()
        timePasses()
        release.shown()
        busy = false
        release.workEnded()
        assertEquals(0, releases)
    }
}
