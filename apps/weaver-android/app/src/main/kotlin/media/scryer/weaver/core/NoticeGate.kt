// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

/**
 * Decides when the ongoing notification is posted again. A change of [key] (state, job count,
 * paused) posts at once; a change of text alone (speeds) posts at most once per [minIntervalMs];
 * an unchanged notification is never posted again. A text held back is due [heldForMs] later, so
 * that the last change is shown even when no other follows it.
 */
class NoticeGate(private val minIntervalMs: Long) {
    private var lastKey: String? = null
    private var lastText: String? = null
    private var lastAtMs = 0L

    @Synchronized
    fun shouldPost(key: String, text: String, nowMs: Long): Boolean {
        val post = when {
            key != lastKey -> true
            text == lastText -> false
            else -> nowMs - lastAtMs >= minIntervalMs
        }
        if (post) record(key, text, nowMs)
        return post
    }

    /** How long a change of [text] alone is still held back; null when there is nothing to post. */
    @Synchronized
    fun heldForMs(text: String, nowMs: Long): Long? =
        if (text == lastText) null else (minIntervalMs - (nowMs - lastAtMs)).coerceAtLeast(0)

    /** Notes a notification posted by another path, such as startForeground. */
    @Synchronized
    fun record(key: String, text: String, nowMs: Long) {
        lastKey = key
        lastText = text
        lastAtMs = nowMs
    }

    @Synchronized
    fun reset() {
        lastKey = null
        lastText = null
        lastAtMs = 0L
    }
}
