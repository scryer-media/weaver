// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.ui

import android.content.ClipData
import android.content.ComponentName
import android.content.Context
import android.content.Intent
import android.webkit.MimeTypeMap
import androidx.core.content.FileProvider
import java.io.File
import java.io.FileInputStream
import java.io.IOException
import media.scryer.weaver.core.MediaFiles
import media.scryer.weaver.server.Storage

/** Shows a downloaded file in another app, such as a video player. */
object OpenFile {
    /**
     * The intent that opens the file at [path], which the other app may read
     * and nothing else. Null for a path that is no file in this app's media
     * folders, or one Android does not let this app read. Blocks: call off the
     * main thread.
     */
    fun intent(context: Context, path: String): Intent? {
        val roots = Storage.options(context).map { it.root } + Storage.appMedia(context)
        val file = MediaFiles.inside(path, roots) ?: return null
        try {
            FileInputStream(file).close()
        } catch (_: IOException) {
            return null
        }
        val uri = FileProvider.getUriForFile(context, LogShare.authority(context), file)
        val view = Intent(Intent.ACTION_VIEW)
            .setDataAndType(uri, typeOf(file))
            .addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION)
            .apply { clipData = ClipData.newRawUri(null, uri) }
        // Weaver takes some of these types itself, and any type Android does
        // not know. It is where the file comes from, so it is left out.
        val own = context.packageManager.queryIntentActivities(Intent(view).setPackage(context.packageName), 0)
            .map { ComponentName(it.activityInfo.packageName, it.activityInfo.name) }
        if (own.isEmpty()) return view
        return Intent.createChooser(view, null)
            .putExtra(Intent.EXTRA_EXCLUDE_COMPONENTS, own.toTypedArray())
            .addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION)
    }

    /** The file's type by its extension; one Android does not know is offered to every app. */
    private fun typeOf(file: File): String =
        MimeTypeMap.getSingleton().getMimeTypeFromExtension(file.extension.lowercase()) ?: "*/*"
}
