// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.ui

import android.content.ContentResolver
import android.content.Context
import android.content.Intent
import android.net.Uri
import android.provider.OpenableColumns
import androidx.core.content.IntentCompat
import java.io.FileNotFoundException
import java.io.IOException
import media.scryer.weaver.core.Bridge
import media.scryer.weaver.core.ByteBudget
import media.scryer.weaver.core.FileNames
import media.scryer.weaver.core.OpenItem
import media.scryer.weaver.core.SenderStoppedException
import media.scryer.weaver.core.SenderWatch
import media.scryer.weaver.core.TooLargeException

/** NZBs, torrents and magnet links handed to the app by other apps. */
object Incoming {
    sealed interface Source {
        data class Link(val uri: String) : Source
        data class Content(val uri: Uri, val mimeType: String?) : Source
    }

    /** Why a hand-over was read no further. The files read before that are kept. */
    enum class Ending { ALL_READ, TOO_LARGE, SENDER_STOPPED }

    /** [refused] counts files of a kind Weaver does not take; [unreadable] those it could not open. */
    data class Outcome(val items: List<OpenItem>, val refused: Int, val unreadable: Int, val ending: Ending)

    private val senderWatch = SenderWatch()

    /** What the intent offers, validated; empty when it offers nothing this app takes. */
    fun sources(intent: Intent, ownAuthority: String): List<Source> {
        return when (intent.action) {
            Intent.ACTION_VIEW -> {
                val data = intent.data ?: return emptyList()
                when (data.scheme?.lowercase()) {
                    "magnet" -> listOfNotNull(Bridge.cleanMagnet(data.toString())?.let(Source::Link))
                    ContentResolver.SCHEME_CONTENT -> content(data, intent.type, ownAuthority)
                    else -> emptyList()
                }
            }
            Intent.ACTION_SEND -> {
                val stream = IntentCompat.getParcelableExtra(intent, Intent.EXTRA_STREAM, Uri::class.java)
                if (stream != null && stream.scheme == ContentResolver.SCHEME_CONTENT) {
                    content(stream, intent.type, ownAuthority)
                } else {
                    listOfNotNull(Bridge.findMagnet(intent.getStringExtra(Intent.EXTRA_TEXT))?.let(Source::Link))
                }
            }
            Intent.ACTION_SEND_MULTIPLE ->
                IntentCompat.getParcelableArrayListExtra(intent, Intent.EXTRA_STREAM, Uri::class.java)
                    .orEmpty()
                    .asSequence()
                    .filter { it.scheme == ContentResolver.SCHEME_CONTENT }
                    .take(Bridge.MAX_OPEN_ITEMS)
                    .flatMap { content(it, null, ownAuthority) }
                    .toList()
            else -> emptyList()
        }
    }

    private fun content(uri: Uri, type: String?, ownAuthority: String): List<Source> =
        if (uri.authority == null || uri.authority == ownAuthority) emptyList() else listOf(Source.Content(uri, type))

    /** Reads every file within one shared allowance. Blocks: call off the main thread. */
    fun read(context: Context, sources: List<Source>): Outcome {
        val budget = ByteBudget()
        val items = ArrayList<OpenItem>()
        var refused = 0
        var unreadable = 0
        for (source in sources) {
            when (source) {
                is Source.Link -> items += OpenItem.Link(source.uri)
                is Source.Content -> {
                    try {
                        readFile(context.contentResolver, source, budget)?.let { items += it } ?: refused++
                    } catch (_: TooLargeException) {
                        return Outcome(items, refused + 1, unreadable, Ending.TOO_LARGE)
                    } catch (_: SenderStoppedException) {
                        return Outcome(items, refused, unreadable + 1, Ending.SENDER_STOPPED)
                    } catch (_: FileNotFoundException) {
                        unreadable++
                    } catch (_: IOException) {
                        unreadable++
                    } catch (_: SecurityException) {
                        unreadable++
                    } catch (_: IllegalArgumentException) {
                        unreadable++
                    }
                }
            }
        }
        return Outcome(items, refused, unreadable, Ending.ALL_READ)
    }

    private fun readFile(resolver: ContentResolver, source: Source.Content, budget: ByteBudget): OpenItem.File? {
        var displayName: String? = null
        var size = -1L
        resolver.query(source.uri, arrayOf(OpenableColumns.DISPLAY_NAME, OpenableColumns.SIZE), null, null, null)?.use { cursor ->
            if (cursor.moveToFirst()) {
                val nameColumn = cursor.getColumnIndex(OpenableColumns.DISPLAY_NAME)
                val sizeColumn = cursor.getColumnIndex(OpenableColumns.SIZE)
                if (nameColumn >= 0 && !cursor.isNull(nameColumn)) displayName = cursor.getString(nameColumn)
                if (sizeColumn >= 0 && !cursor.isNull(sizeColumn)) size = cursor.getLong(sizeColumn)
            }
        }
        if (size > budget.limit - budget.used) throw TooLargeException(budget.limit)
        val mime = source.mimeType ?: resolver.getType(source.uri)
        val name = FileNames.clean(displayName ?: source.uri.lastPathSegment, "download")
        val kind = FileNames.kindOf(name, mime) ?: return null
        val bytes = resolver.openInputStream(source.uri)?.use { senderWatch.reading(it, budget::read) } ?: return null
        if (bytes.isEmpty() || !FileNames.looksLike(kind, bytes)) return null
        return OpenItem.File(FileNames.withExtension(name, kind), bytes)
    }
}
