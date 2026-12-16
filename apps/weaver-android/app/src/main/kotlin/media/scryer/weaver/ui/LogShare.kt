// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.ui

import android.content.Context
import android.net.Uri
import androidx.core.content.FileProvider
import java.io.File
import java.io.IOException
import java.io.RandomAccessFile
import media.scryer.weaver.core.LogRedaction
import media.scryer.weaver.server.WeaverService

/** Makes a redacted copy of the end of the server log, for sharing. */
object LogShare {
    private const val TAIL_BYTES = 512 * 1024L

    /** Blocks: call off the main thread. Null when there is no log yet. */
    fun prepare(context: Context, secrets: Collection<String>): Uri? {
        val source = WeaverService.logFile(context)
        if (!source.isFile) return null
        val text = try {
            RandomAccessFile(source, "r").use { file ->
                val start = (file.length() - TAIL_BYTES).coerceAtLeast(0)
                file.seek(start)
                val bytes = ByteArray((file.length() - start).toInt())
                file.readFully(bytes)
                String(bytes, Charsets.UTF_8)
            }
        } catch (_: IOException) {
            return null
        }
        val lines = text.lineSequence().drop(if (text.length >= TAIL_BYTES) 1 else 0)
            .mapNotNull { LogRedaction.redact(it, secrets) }
        val folder = File(context.cacheDir, "shared").apply { mkdirs() }
        val copy = File(folder, "weaver-log.txt")
        try {
            copy.bufferedWriter().use { out -> lines.forEach { out.appendLine(it) } }
        } catch (_: IOException) {
            return null
        }
        return FileProvider.getUriForFile(context, authority(context), copy)
    }

    fun authority(context: Context) = context.packageName + ".files"
}
