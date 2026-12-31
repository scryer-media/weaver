// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import android.content.ComponentCallbacks2

/**
 * Decides when the page is let go while the window is hidden: once it has been hidden for [delayMs]
 * without a break, or at once when Android runs low on memory. Work the page must finish holds the
 * release back until [workEnded]. Use from one thread.
 */
class HiddenRelease(
    private val delayMs: Long,
    private val scheduler: Scheduler,
    private val busy: () -> Boolean,
    private val release: () -> Unit,
) {
    fun interface Scheduler {
        /** Runs [task] once after [delayMs]; the answer cancels it. */
        fun after(delayMs: Long, task: () -> Unit): () -> Unit
    }

    /** DUE: the page should have gone, and waits for its work to end. */
    private enum class State { SHOWN, HIDDEN, DUE, RELEASED }

    private var state = State.SHOWN
    private var cancel: (() -> Unit)? = null

    /** True from a release until the window is shown again. */
    val released: Boolean get() = state == State.RELEASED

    fun hidden() {
        if (state != State.SHOWN) return
        state = State.HIDDEN
        cancel = scheduler.after(delayMs) { due() }
    }

    /** The window is back, or gone for good: nothing is released any more. */
    fun shown() {
        stopWaiting()
        state = State.SHOWN
    }

    /** Takes the level given to onTrimMemory. */
    fun trim(level: Int) {
        if (isPressure(level)) due()
    }

    fun workEnded() {
        if (state == State.DUE) due()
    }

    private fun due() {
        if (state != State.HIDDEN && state != State.DUE) return
        stopWaiting()
        if (busy()) {
            state = State.DUE
            return
        }
        state = State.RELEASED
        release()
    }

    private fun stopWaiting() {
        cancel?.invoke()
        cancel = null
    }

    companion object {
        /**
         * RUNNING_LOW or worse. UI_HIDDEN has a number in that range, but only says that the window
         * was hidden, which happens every time.
         */
        @Suppress("DEPRECATION")
        private fun isPressure(level: Int): Boolean =
            level >= ComponentCallbacks2.TRIM_MEMORY_RUNNING_LOW && level != ComponentCallbacks2.TRIM_MEMORY_UI_HIDDEN
    }
}
