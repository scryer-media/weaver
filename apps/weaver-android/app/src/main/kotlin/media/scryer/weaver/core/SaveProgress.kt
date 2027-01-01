// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

/**
 * Whether the page is saving a file: from its first part being queued until the last one is
 * written or the save fails. Use from one thread.
 */
class SaveProgress {
    enum class State { IDLE, SAVING }

    private var queued = 0
    private var moreToCome = false

    val state: State get() = if (queued > 0 || moreToCome) State.SAVING else State.IDLE

    fun partQueued() {
        queued++
    }

    /** One queued part is dealt with. A failed one ended its save. */
    fun partDone(last: Boolean, failed: Boolean) {
        queued--
        moreToCome = !last && !failed
    }
}
