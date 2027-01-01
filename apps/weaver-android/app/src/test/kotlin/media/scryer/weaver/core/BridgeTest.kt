// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import java.util.Base64
import org.json.JSONObject
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Test

class BridgeTest {
    private fun appearance(dark: Boolean, palette: Palette, override: Pair<String, Any>? = null): String {
        val colors = JSONObject()
        for ((key, value) in palette.toMap()) colors.put(key, Palette.toHex(value))
        override?.let { colors.put(it.first, it.second) }
        return JSONObject().put("type", "appearance").put("dark", dark).put("colors", colors).toString()
    }

    @Test fun simpleMessages() {
        assertEquals(WebMessage.Hello, Bridge.parse("""{"type":"hello"}"""))
        assertEquals(WebMessage.OpenDevice, Bridge.parse("""{"type":"openDevice"}"""))
        assertNull(Bridge.parse("""{"type":"exec","cmd":"rm"}"""))
        assertNull(Bridge.parse("hello"))
        assertNull(Bridge.parse(null))
        assertNull(Bridge.parse("""{"type":"hello","pad":"${"x".repeat(Bridge.MAX_MESSAGE_CHARS)}"}"""))
    }

    @Test fun theLanAddressIsAskedForByIdAndAnswered() {
        assertEquals(WebMessage.LanAddress(4), Bridge.parse("""{"type":"lanAddress","id":4}"""))
        assertNull(Bridge.parse("""{"type":"lanAddress"}"""))
        assertNull(Bridge.parse("""{"type":"lanAddress","id":"4"}"""))
        val found = JSONObject(Bridge.lanAddressAnswer(4, "192.168.1.42"))
        assertEquals("lanAddress", found.getString("type"))
        assertEquals(4, found.getInt("id"))
        assertEquals("192.168.1.42", found.getString("address"))
        assertEquals(true, JSONObject(Bridge.lanAddressAnswer(4, null)).isNull("address"))
    }

    @Test fun appearanceRoundTripsThePalette() {
        assertEquals(WebMessage.Appearance(Palette.DARK), Bridge.parse(appearance(true, Palette.DARK)))
        assertEquals(WebMessage.Appearance(Palette.LIGHT), Bridge.parse(appearance(false, Palette.LIGHT)))
    }

    @Test fun appearanceRefusesAnythingIncomplete() {
        assertNull(Bridge.parse(appearance(true, Palette.DARK, "accent" to "red")))
        assertNull(Bridge.parse(appearance(true, Palette.DARK, "accent" to "#12345")))
        assertNull(Bridge.parse(appearance(true, Palette.DARK, "accent" to 0x123456)))
        assertNull(Bridge.parse(appearance(true, Palette.DARK, "fg" to "rgb(1,2,3)")))
        val missing = JSONObject(appearance(true, Palette.DARK))
        missing.getJSONObject("colors").remove("error")
        assertNull(Bridge.parse(missing.toString()))
        val noDark = JSONObject(appearance(true, Palette.DARK)).put("dark", "yes")
        assertNull(Bridge.parse(noDark.toString()))
    }

    @Test fun aFilesPartsAreRead() {
        val first = Bridge.parse("""{"type":"save","id":3,"name":"a.csv","mime":"text/csv","base64":"AAH/","last":false}""") as WebMessage.Save
        assertEquals(3, first.id)
        assertEquals("a.csv", first.name)
        assertEquals("text/csv", first.mime)
        assertEquals(listOf<Byte>(0, 1, -1), first.bytes.toList())
        assertEquals(false, first.last)
        val last = Bridge.parse("""{"type":"save","id":3,"base64":"","last":true}""") as WebMessage.Save
        assertNull(last.name)
        assertEquals(0, last.bytes.size)
        assertEquals(true, last.last)
    }

    @Test fun aFilesPartMustBeWhole() {
        assertNull(Bridge.parse("""{"type":"save","name":"a","base64":"AAH/","last":true}"""))
        assertNull(Bridge.parse("""{"type":"save","id":"3","base64":"AAH/","last":true}"""))
        assertNull(Bridge.parse("""{"type":"save","id":3,"base64":"*","last":true}"""))
        assertNull(Bridge.parse("""{"type":"save","id":3,"base64":"AAH/"}"""))
        assertNull(Bridge.parse("""{"type":"save","id":3,"last":true,"base64":"${"A".repeat(Bridge.MAX_SAVE_CHARS)}"}"""))
        // A full part from the page fits.
        val full = "A".repeat(192 * 1024 / 3 * 4)
        assertEquals(192 * 1024, (Bridge.parse("""{"type":"save","id":3,"base64":"$full","last":false}""") as WebMessage.Save).bytes.size)
    }

    @Test fun aFileToOpenNeedsAnIdAndAFullPath() {
        val path = "/storage/emulated/0/Android/media/x/complete/A \"b\" é.mkv"
        val data = JSONObject().put("type", "openFile").put("id", 5).put("path", path).toString()
        assertEquals(WebMessage.OpenFile(5, path), Bridge.parse(data))
        assertNull(Bridge.parse("""{"type":"openFile","id":5,"path":"complete/a.mkv"}"""))
        assertNull(Bridge.parse("""{"type":"openFile","id":5,"path":"/a\u0000.mkv"}"""))
        assertNull(Bridge.parse("""{"type":"openFile","id":"5","path":"/a.mkv"}"""))
        assertNull(Bridge.parse("""{"type":"openFile","path":"/a.mkv"}"""))
        val answer = JSONObject(Bridge.openFileAnswer(5, "No app"))
        assertEquals("opened", answer.getString("type"))
        assertEquals(5, answer.getInt("id"))
        assertEquals(false, answer.getBoolean("ok"))
        assertEquals("No app", answer.getString("message"))
    }

    @Test fun theAnswerSaysWhetherToGoOn() {
        val ok = JSONObject(Bridge.saveAnswer(3, null))
        assertEquals("saved", ok.getString("type"))
        assertEquals(3, ok.getInt("id"))
        assertEquals(true, ok.getBoolean("ok"))
        val failed = JSONObject(Bridge.saveAnswer(4, "No room"))
        assertEquals(false, failed.getBoolean("ok"))
        assertEquals("No room", failed.getString("message"))
    }

    @Test fun openMessageCarriesLinksAndFiles() {
        val bytes = byteArrayOf(0, 1, 2, -1)
        val record = JSONObject(Bridge.openMessage(listOf(OpenItem.Link("magnet:?xt=urn:btih:abc"), OpenItem.File("a.nzb", bytes))))
        assertEquals("open", record.getString("type"))
        val items = record.getJSONArray("items")
        assertEquals("link", items.getJSONObject(0).getString("kind"))
        assertEquals("magnet:?xt=urn:btih:abc", items.getJSONObject(0).getString("uri"))
        val file = items.getJSONObject(1)
        assertEquals("a.nzb", file.getString("name"))
        assertEquals(bytes.toList(), Base64.getDecoder().decode(file.getString("base64")).toList())
    }

    @Test fun magnets() {
        val good = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&dn=x"
        assertEquals(good, Bridge.cleanMagnet(good))
        assertNull(Bridge.cleanMagnet("magnet:?dn=only-a-name"))
        assertNull(Bridge.cleanMagnet("magnet:?xt=urn:btih:a b"))
        assertNull(Bridge.cleanMagnet("magnet:?xt=urn:btih:a\nb"))
        assertNull(Bridge.cleanMagnet("http://x/?xt=urn:btih:a"))
        assertNull(Bridge.cleanMagnet("magnet:?xt=urn:" + "a".repeat(Bridge.MAX_LINK_CHARS)))
        assertEquals(good, Bridge.findMagnet("Look at this: $good and more"))
        assertEquals(good, Bridge.findMagnet("<a href=\"$good\">x</a>"))
        assertNull(Bridge.findMagnet("no link here"))
    }

    @Test fun openMessagesStayWithinThePageLimits() {
        val links = (1..130).map { OpenItem.Link("magnet:?xt=urn:btih:$it") }
        val byCount = Bridge.openMessages(links)
        assertEquals(listOf(64, 64, 2), byCount.map { JSONObject(it).getJSONArray("items").length() })

        val big = ByteArray((Bridge.MAX_OPEN_BYTES / 2 + 1).toInt())
        val files = listOf(OpenItem.File("a.nzb", big), OpenItem.File("b.nzb", big), OpenItem.Link("magnet:?xt=urn:btih:x"))
        val byBytes = Bridge.openMessages(files)
        assertEquals(listOf(1, 2), byBytes.map { JSONObject(it).getJSONArray("items").length() })
        assertEquals(emptyList<String>(), Bridge.openMessages(emptyList()))
    }

    @Test fun magnetRefusesAnyWhitespace() {
        assertNull(Bridge.cleanMagnet("magnet:?xt=urn:btih:abc\u00a0x"))
        assertNull(Bridge.cleanMagnet("magnet:?xt=urn:btih:abc\u2028x"))
    }
}
