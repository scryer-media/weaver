// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.ui

import android.content.ContentValues
import android.content.Context
import android.net.Uri
import android.provider.MediaStore
import android.webkit.URLUtil
import java.io.IOException
import java.io.OutputStream
import java.net.HttpURLConnection
import java.net.URL
import media.scryer.weaver.core.FileNames
import media.scryer.weaver.core.Origins
import media.scryer.weaver.core.WebMessage

/**
 * Saves a file the web offers for download, such as a backup or an NZB, into
 * the shared Downloads collection. Only the local server's own URLs are
 * fetched, and only they ever see the session cookie.
 */
object Downloads {
    sealed interface Result {
        data class Saved(val name: String) : Result
        data object Refused : Result
        data object Failed : Result
    }

    /**
     * Writes a file the page sends in parts. One at a time: the first part of
     * another drops what came before it. Blocks: use from one background thread.
     */
    class PageSave(private val context: Context) {
        private class Open(val id: Int, val name: String, val target: Uri, val output: OutputStream)

        private var open: Open? = null

        /** The saved file's name after its last part, null while there is more to come. */
        fun write(part: WebMessage.Save): String? {
            try {
                if (part.name != null) begin(part.id, part.name, part.mime)
                val file = open?.takeIf { it.id == part.id } ?: throw IOException("No such save")
                file.output.write(part.bytes)
                if (!part.last) return null
                file.output.close()
                publish(context, file.target)
                open = null
                return file.name
            } catch (error: Exception) {
                discard()
                throw error
            }
        }

        private fun begin(id: Int, rawName: String, mime: String?) {
            discard()
            val type = mime?.substringBefore(';')?.trim()?.ifEmpty { null } ?: "application/octet-stream"
            val name = FileNames.clean(rawName, "weaver-download")
            val target = pending(context, name, type) ?: throw IOException("No target")
            val output = context.contentResolver.openOutputStream(target)
            if (output == null) {
                context.contentResolver.delete(target, null, null)
                throw IOException("No output")
            }
            open = Open(id, name, target, output)
        }

        /** Ends an unfinished file and removes it. */
        fun discard() {
            val file = open ?: return
            open = null
            try {
                file.output.close()
            } catch (_: IOException) {
                // It is being removed.
            }
            context.contentResolver.delete(file.target, null, null)
        }
    }

    /** An entry in the shared Downloads that nothing else sees until it is published. */
    private fun pending(context: Context, name: String, type: String): Uri? {
        val values = ContentValues().apply {
            put(MediaStore.Downloads.DISPLAY_NAME, name)
            put(MediaStore.Downloads.MIME_TYPE, type)
            put(MediaStore.Downloads.IS_PENDING, 1)
        }
        return context.contentResolver.insert(MediaStore.Downloads.EXTERNAL_CONTENT_URI, values)
    }

    private fun publish(context: Context, target: Uri) {
        val values = ContentValues().apply { put(MediaStore.Downloads.IS_PENDING, 0) }
        context.contentResolver.update(target, values, null, null)
    }

    /** Blocks: call off the main thread. `cookie` is the CookieManager value for this URL. */
    fun save(
        context: Context,
        url: String,
        origin: String,
        cookie: String?,
        userAgent: String,
        contentDisposition: String?,
        mimeType: String?,
    ): Result {
        if (!Origins.isSameOrigin(url, origin)) return Result.Refused
        val connection = try {
            URL(url).openConnection() as HttpURLConnection
        } catch (_: IOException) {
            return Result.Failed
        }
        connection.instanceFollowRedirects = false
        connection.connectTimeout = 15_000
        connection.readTimeout = 60_000
        connection.setRequestProperty("User-Agent", userAgent)
        if (!cookie.isNullOrEmpty()) connection.setRequestProperty("Cookie", cookie)
        try {
            if (connection.responseCode != HttpURLConnection.HTTP_OK) return Result.Failed
            val type = connection.contentType?.substringBefore(';')?.trim() ?: mimeType ?: "application/octet-stream"
            val guessed = URLUtil.guessFileName(url, connection.getHeaderField("Content-Disposition") ?: contentDisposition, type)
            val name = FileNames.clean(guessed, "weaver-download")
            val resolver = context.contentResolver
            val target = pending(context, name, type) ?: return Result.Failed
            try {
                val output = resolver.openOutputStream(target) ?: throw IOException("No output")
                output.use { out -> connection.inputStream.use { it.copyTo(out, 64 * 1024) } }
                publish(context, target)
            } catch (error: IOException) {
                resolver.delete(target, null, null)
                throw error
            }
            return Result.Saved(name)
        } catch (_: IOException) {
            return Result.Failed
        } finally {
            connection.disconnect()
        }
    }
}
