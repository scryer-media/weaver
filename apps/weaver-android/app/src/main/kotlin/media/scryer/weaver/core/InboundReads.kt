// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit

/**
 * Reads what other apps hand over, one hand-over at a time, on a thread of its
 * own. The other app answers each read and may never do so, so nothing else
 * the app does may wait behind one.
 */
class InboundReads(maxWaiting: Int = MAX_WAITING) {
    private val worker = ThreadPoolExecutor(
        1,
        1,
        IDLE_SECONDS,
        TimeUnit.SECONDS,
        ArrayBlockingQueue(maxWaiting),
        { Thread(it, "weaver-inbound").apply { isDaemon = true } },
        ThreadPoolExecutor.AbortPolicy(),
    ).apply { allowCoreThreadTimeOut(true) }

    /** False, and [read] is not run, when too many hand-overs are waiting. */
    fun submit(read: Runnable): Boolean = try {
        worker.execute(read)
        true
    } catch (_: RejectedExecutionException) {
        false
    }

    companion object {
        /** Each is one share or open by the person. */
        const val MAX_WAITING = 32
        private const val IDLE_SECONDS = 30L
    }
}
