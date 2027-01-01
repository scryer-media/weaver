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
class InboundReads(maxWaiting: Int = MAX_WAITING, val watch: SenderWatch = SenderWatch()) {
    /** What became of a hand-over: it is read, or too many wait, or too many senders never answered. */
    enum class Admission { TAKEN, FULL, SENDERS_STUCK }

    private val worker = ThreadPoolExecutor(
        1,
        1,
        IDLE_SECONDS,
        TimeUnit.SECONDS,
        ArrayBlockingQueue(maxWaiting),
        { Thread(it, "weaver-inbound").apply { isDaemon = true } },
        ThreadPoolExecutor.AbortPolicy(),
    ).apply { allowCoreThreadTimeOut(true) }

    /**
     * Runs [read] only when it is [Admission.TAKEN]. One that asks no other app for anything, as
     * [asksSender] says, is not held up by senders that never answered.
     */
    fun submit(asksSender: Boolean, read: Runnable): Admission {
        if (asksSender && watch.exhausted) return Admission.SENDERS_STUCK
        return try {
            worker.execute(read)
            Admission.TAKEN
        } catch (_: RejectedExecutionException) {
            Admission.FULL
        }
    }

    companion object {
        /** Each is one share or open by the person. */
        const val MAX_WAITING = 32
        private const val IDLE_SECONDS = 30L
    }
}
