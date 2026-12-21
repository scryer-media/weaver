// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

object FilePickers {
    private const val TV_STUBS = "com.android.tv.frameworkpackagestubs"
    private const val PHOTO_PICKER = ".photopicker"

    /** The first of these packages that can pick any file, or null when none can. */
    fun choose(packages: List<String>): String? =
        packages.firstOrNull { it != TV_STUBS && !it.endsWith(PHOTO_PICKER) && !it.startsWith("com.android.providers.media") && it != "com.google.android.providers.media.module" }
}
