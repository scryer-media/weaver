// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import java.util.Base64
import org.json.JSONArray
import org.json.JSONException
import org.json.JSONObject

/** A message the web screen posts to the app. */
sealed interface WebMessage {
    data object Hello : WebMessage
    data class Appearance(val palette: Palette) : WebMessage
    data object OpenDevice : WebMessage

    /** Show a downloaded file in another app. */
    data class OpenFile(val id: Int, val path: String) : WebMessage

    /** Which address other devices on the local network reach this one at. */
    data class LanAddress(val id: Int) : WebMessage

    /** One part of a file the page made. The first carries its name; `last` ends it. */
    class Save(val id: Int, val name: String?, val mime: String?, val bytes: ByteArray, val last: Boolean) : WebMessage
}

/** An item the app hands the web's Add dialog. */
sealed interface OpenItem {
    data class Link(val uri: String) : OpenItem
    class File(val name: String, val bytes: ByteArray) : OpenItem
}

object Bridge {
    const val OBJECT_NAME = "weaverAndroid"
    const val MAX_MESSAGE_CHARS = 8 * 1024
    /** One part of a file being saved, which the page keeps to 192 KiB of data. */
    const val MAX_SAVE_CHARS = 512 * 1024
    /** The page's limits for one `open` message (android-bridge.ts); a message past any is refused whole. */
    const val MAX_LINK_CHARS = 16 * 1024
    const val MAX_OPEN_ITEMS = 64
    const val MAX_OPEN_BYTES = ByteBudget.DEFAULT_LIMIT

    /** Longest shared text searched for a magnet link. */
    const val MAX_SHARED_TEXT_CHARS = 64 * 1024

    fun parse(data: String?): WebMessage? {
        if (data == null || data.length > MAX_SAVE_CHARS) return null
        val record = try {
            JSONObject(data)
        } catch (_: JSONException) {
            return null
        }
        val type = record.optString("type")
        if (type != "save" && data.length > MAX_MESSAGE_CHARS) return null
        return try {
            when (type) {
                "hello" -> WebMessage.Hello
                "openDevice" -> WebMessage.OpenDevice
                "appearance" -> appearance(record)
                "openFile" -> openFile(record)
                "lanAddress" -> (record.get("id") as? Int)?.let(WebMessage::LanAddress)
                "save" -> save(record)
                else -> null
            }
        } catch (_: JSONException) {
            null
        }
    }

    private fun openFile(record: JSONObject): WebMessage.OpenFile? {
        val id = record.get("id") as? Int ?: return null
        val path = record.get("path") as? String ?: return null
        if (!path.startsWith('/') || path.any { it == '\u0000' }) return null
        return WebMessage.OpenFile(id, path)
    }

    private fun save(record: JSONObject): WebMessage.Save? {
        val id = record.get("id") as? Int ?: return null
        val last = record.get("last") as? Boolean ?: return null
        val bytes = try {
            Base64.getDecoder().decode(record.get("base64") as? String ?: return null)
        } catch (_: IllegalArgumentException) {
            return null
        }
        return WebMessage.Save(id, record.opt("name") as? String, record.opt("mime") as? String, bytes, last)
    }

    /** The answer to one part of a file: go on (or done), or why it failed. */
    fun saveAnswer(id: Int, failure: String?): String = answer("saved", id, failure)

    /** The answer to a file to open: another app has it, or why none does. */
    fun openFileAnswer(id: Int, failure: String?): String = answer("opened", id, failure)

    /** The local network's address, or null where this device is on none. */
    fun lanAddressAnswer(id: Int, address: String?): String =
        JSONObject().put("type", "lanAddress").put("id", id).put("address", address ?: JSONObject.NULL).toString()

    private fun answer(type: String, id: Int, failure: String?): String =
        JSONObject().put("type", type).put("id", id).put("ok", failure == null).put("message", failure.orEmpty()).toString()

    private fun appearance(record: JSONObject): WebMessage.Appearance? {
        val dark = record.get("dark") as? Boolean ?: return null
        val colors = record.get("colors") as? JSONObject ?: return null
        val map = HashMap<String, String>()
        for (key in Palette.KEYS) map[key] = colors.get(key) as? String ?: return null
        return Palette.fromColors(dark, map)?.let(WebMessage::Appearance)
    }

    /**
     * The `open` messages for [items], split so that none passes the page's
     * item count or byte total. Each file is already within the byte total.
     */
    fun openMessages(items: List<OpenItem>): List<String> {
        val messages = ArrayList<String>()
        var batch = ArrayList<OpenItem>()
        var bytes = 0L
        for (item in items) {
            val size = (item as? OpenItem.File)?.bytes?.size?.toLong() ?: 0L
            if (batch.isNotEmpty() && (batch.size == MAX_OPEN_ITEMS || bytes + size > MAX_OPEN_BYTES)) {
                messages += openMessage(batch)
                batch = ArrayList()
                bytes = 0
            }
            batch += item
            bytes += size
        }
        if (batch.isNotEmpty()) messages += openMessage(batch)
        return messages
    }

    fun openMessage(items: List<OpenItem>): String {
        val list = JSONArray()
        for (item in items) {
            when (item) {
                is OpenItem.Link -> list.put(JSONObject().put("kind", "link").put("uri", item.uri))
                is OpenItem.File -> list.put(
                    JSONObject()
                        .put("kind", "file")
                        .put("name", item.name)
                        .put("base64", Base64.getEncoder().encodeToString(item.bytes)),
                )
            }
        }
        return JSONObject().put("type", "open").put("items", list).toString()
    }

    /** The first magnet link in shared text, cleaned. */
    fun findMagnet(text: String?): String? {
        if (text == null || text.length > MAX_SHARED_TEXT_CHARS) return null
        val start = text.indexOf("magnet:?", ignoreCase = true)
        if (start < 0) return null
        val end = text.indexOfFirst(start) { it.isWhitespace() || it == '"' || it == '<' || it == '>' }
        return cleanMagnet(text.substring(start, if (end < 0) text.length else end))
    }

    private inline fun String.indexOfFirst(from: Int, predicate: (Char) -> Boolean): Int {
        for (i in from until length) if (predicate(this[i])) return i
        return -1
    }

    /** A magnet link fit to hand over: the scheme, an info hash, and a bounded length. */
    fun cleanMagnet(uri: String?): String? {
        if (uri == null || uri.length > MAX_LINK_CHARS) return null
        if (!uri.regionMatches(0, "magnet:?", 0, 8, ignoreCase = true)) return null
        if (uri.any { Character.isISOControl(it) || it.isWhitespace() }) return null
        if (!uri.contains("xt=urn:", ignoreCase = true)) return null
        return uri
    }
}
