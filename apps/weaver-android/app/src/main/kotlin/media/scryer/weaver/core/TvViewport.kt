// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import kotlin.math.roundToInt

/** The width the web interface is laid out at on a TV, whatever the panel's. */
object TvViewport {
    private const val WIDTH = 1280

    /** Android's density at which one CSS pixel is one device pixel. */
    private const val BASELINE_DPI = 160

    /** The density at which a display this many pixels wide is [WIDTH] CSS pixels wide. */
    fun densityDpi(displayWidthPx: Int): Int = (BASELINE_DPI * displayWidthPx.toDouble() / WIDTH).roundToInt()
}
