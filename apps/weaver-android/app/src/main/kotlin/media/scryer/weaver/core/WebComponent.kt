// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

/** Whether Android's WebView can draw the web interface. */
object WebComponent {
    /** The first version with everything the interface's styles need (CSS `color-mix`). */
    const val MIN_VERSION = 111

    /** `versionName` is null when there is no WebView. One that names no number is given a try. */
    fun isOutdated(versionName: String?): Boolean {
        val major = versionName?.substringBefore('.')?.toIntOrNull() ?: return false
        return major < MIN_VERSION
    }
}
