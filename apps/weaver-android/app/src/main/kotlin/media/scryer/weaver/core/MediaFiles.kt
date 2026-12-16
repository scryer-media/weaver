// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import java.io.File
import java.io.IOException

object MediaFiles {
    /**
     * The file at [path] if it is a regular file inside one of [roots] once
     * every link and `..` in it is followed, else null. Blocks: reads the disk.
     */
    fun inside(path: String, roots: List<File>): File? =
        try {
            val file = File(path).canonicalFile
            file.takeIf { it.isFile && roots.any { root -> it.startsWith(root.canonicalFile) } }
        } catch (_: IOException) {
            null
        }
}
