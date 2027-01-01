// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

/**
 * Files and links waiting for the page, bounded in count and bytes over every
 * hand-over together.
 */
class PendingOpens(private val maxItems: Int = MAX_ITEMS, private val maxBytes: Long = ByteBudget.DEFAULT_LIMIT) {
    private val items = ArrayList<OpenItem>()
    private var bytes = 0L

    val isEmpty: Boolean get() = items.isEmpty()

    /** Keeps all of one hand-over, or none of it when it would pass either bound. */
    fun add(handedOver: List<OpenItem>): Boolean {
        val more = handedOver.sumOf(::held)
        if (items.size + handedOver.size > maxItems || bytes + more > maxBytes) return false
        items += handedOver
        bytes += more
        return true
    }

    fun takeAll(): List<OpenItem> {
        val taken = items.toList()
        items.clear()
        bytes = 0
        return taken
    }

    private fun held(item: OpenItem): Long = when (item) {
        is OpenItem.File -> item.bytes.size.toLong()
        is OpenItem.Link -> item.uri.length.toLong()
    }

    companion object {
        /** Four full hand-overs. */
        const val MAX_ITEMS = 4 * Bridge.MAX_OPEN_ITEMS
    }
}
