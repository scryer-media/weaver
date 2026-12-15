// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

object FileNames {
    const val MAX_CHARS = 120
    private const val RESERVED = "<>:\"/\\|?*"

    /**
     * A name safe to show and to store: the last path segment only, no
     * control or reserved characters, no leading dots, bounded length with
     * the extension kept.
     */
    fun clean(raw: String?, fallback: String): String {
        val segment = raw.orEmpty().substringAfterLast('/').substringAfterLast('\\')
        val kept = StringBuilder()
        for (ch in segment) {
            when {
                Character.isISOControl(ch) -> Unit
                Character.getType(ch) == Character.FORMAT.toInt() -> Unit
                ch in RESERVED -> kept.append('_')
                else -> kept.append(ch)
            }
        }
        var name = kept.toString().trim().trimStart('.').trimEnd('.', ' ')
        if (name.isEmpty()) return fallback
        if (name.length > MAX_CHARS) {
            val dot = name.lastIndexOf('.')
            val ext = if (dot > 0 && name.length - dot <= 16) name.substring(dot) else ""
            name = name.take(MAX_CHARS - ext.length).trimEnd('.', ' ') + ext
        }
        return name
    }

    /** What an incoming file is, judged by name first and then by the type it was sent with. */
    fun kindOf(name: String, mimeType: String?): IncomingKind? {
        val lower = name.lowercase()
        return when {
            lower.endsWith(".nzb") -> IncomingKind.NZB
            lower.endsWith(".torrent") -> IncomingKind.TORRENT
            mimeType == "application/x-nzb" -> IncomingKind.NZB
            mimeType == "application/x-bittorrent" -> IncomingKind.TORRENT
            else -> null
        }
    }

    /**
     * Whether the bytes start as the kind does: an NZB is XML (after an
     * optional byte order mark and white space), a torrent a bencoded
     * dictionary. The server parses either fully; this only stops other files
     * being handed over under a borrowed name.
     */
    fun looksLike(kind: IncomingKind, bytes: ByteArray): Boolean {
        var at = 0
        if (kind == IncomingKind.TORRENT) return bytes.isNotEmpty() && bytes[0] == 'd'.code.toByte()
        if (bytes.size >= 3 && bytes[0] == 0xEF.toByte() && bytes[1] == 0xBB.toByte() && bytes[2] == 0xBF.toByte()) at = 3
        while (at < bytes.size && bytes[at].toInt().toChar() in " \t\r\n") at++
        return at < bytes.size && bytes[at] == '<'.code.toByte()
    }

    /** The name with the extension its kind needs. */
    fun withExtension(name: String, kind: IncomingKind): String {
        val ext = if (kind == IncomingKind.NZB) ".nzb" else ".torrent"
        if (name.lowercase().endsWith(ext)) return name
        return clean(name.take(MAX_CHARS - ext.length) + ext, "download$ext")
    }
}

enum class IncomingKind { NZB, TORRENT }
