// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

/** How much of the window's bottom the on-screen keyboard takes, in px. */
object KeyboardInset {
    /** The part of a TV's screen left to a keyboard that floats and says nothing of its height. */
    private const val FLOATING = 0.45

    /** [reported] is what the keyboard says it covers of a window [height] high. */
    fun bottom(tv: Boolean, visible: Boolean, reported: Int, height: Int): Int =
        if (tv && visible && reported == 0) (height * FLOATING).toInt() else reported
}
