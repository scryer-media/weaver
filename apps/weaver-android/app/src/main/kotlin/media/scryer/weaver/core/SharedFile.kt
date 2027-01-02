// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import java.io.InputStream

/** What the app that holds a file says of it; a [size] below zero is not known. */
data class SharedDetails(val name: String?, val size: Long)

/** A file another app hands over. That app answers each call, or never does. */
interface SharedFile {
    /** The end of its address, for one whose app gives no name. */
    val lastSegment: String?

    /** The type it was sent with. */
    val sentType: String?

    fun details(): SenderCall<SharedDetails>
    fun type(): SenderCall<String?>
    fun open(): SenderCall<InputStream?>
}

/** Reads [file] within [budget]; null for one Weaver does not take. */
fun readShared(file: SharedFile, watch: SenderWatch, budget: ByteBudget): OpenItem.File? {
    val details = watch.answering(file.details())
    if (details.size > budget.limit - budget.used) throw TooLargeException(budget.limit)
    val mime = file.sentType ?: watch.answering(file.type())
    val name = FileNames.clean(details.name ?: file.lastSegment, "download")
    val kind = FileNames.kindOf(name, mime) ?: return null
    val bytes = watch.answering(file.open())?.use { watch.reading(it, budget::read) } ?: return null
    if (bytes.isEmpty() || !FileNames.looksLike(kind, bytes)) return null
    return OpenItem.File(FileNames.withExtension(name, kind), bytes)
}
