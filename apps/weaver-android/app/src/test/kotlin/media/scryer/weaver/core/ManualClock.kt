// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import java.util.concurrent.CountDownLatch

/** A clock the test moves; a task runs when the clock reaches it, unless it was cancelled. */
class ManualClock : HiddenRelease.Scheduler {
    private class Waiting(val due: Long, val task: () -> Unit)

    private val waiting = ArrayList<Waiting>()
    private var at = 0L
    val armed = CountDownLatch(1)

    override fun after(delayMs: Long, task: () -> Unit): () -> Unit {
        val entry = Waiting(synchronized(waiting) { at + delayMs }, task)
        synchronized(waiting) { waiting += entry }
        armed.countDown()
        return { synchronized(waiting) { waiting -= entry } }
    }

    fun advance(ms: Long) {
        val due = synchronized(waiting) {
            at += ms
            waiting.filter { it.due <= at }.also { waiting -= it.toSet() }
        }
        due.forEach { it.task() }
    }

    fun now(): Long = synchronized(waiting) { at }

    fun idle(): Boolean = synchronized(waiting) { waiting.isEmpty() }
}
