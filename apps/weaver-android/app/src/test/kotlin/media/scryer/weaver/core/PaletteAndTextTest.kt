// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Test

class PaletteAndTextTest {
    @Test fun hexParsing() {
        assertEquals(0xff1a1b1e.toInt(), Palette.parseHex("#1a1b1e"))
        assertEquals(0xffABCDEF.toInt(), Palette.parseHex("#ABCDEF"))
        assertNull(Palette.parseHex("1a1b1e"))
        assertNull(Palette.parseHex("#1a1b1"))
        assertNull(Palette.parseHex("#1a1b1eff"))
        assertNull(Palette.parseHex("#gggggg"))
        assertEquals("#1a1b1e", Palette.toHex(0xff1a1b1e.toInt()))
    }

    @Test fun defaultsMatchTheWebTheme() {
        assertEquals("#f4f1e8", Palette.toHex(Palette.LIGHT.app))
        assertEquals("#005e4f", Palette.toHex(Palette.LIGHT.accent))
        assertEquals("#1a1b1e", Palette.toHex(Palette.DARK.app))
        assertEquals("#3fb39c", Palette.toHex(Palette.DARK.accent))
        assertEquals(Palette.KEYS.toSet(), Palette.DARK.toMap().keys)
    }

    @Test fun aPaletteTextCannotBeReadInIsRefused() {
        val good = Palette.DARK.toMap().mapValues { Palette.toHex(it.value) }
        assertEquals(Palette.DARK, Palette.fromColors(true, good))
        assertNull(Palette.fromColors(false, good.mapValues { "#000000" }))
        assertNull(Palette.fromColors(true, good + ("list" to good.getValue("fg"))))
    }

    @Test fun mix() {
        assertEquals("#7f7f7f", Palette.toHex(Palette.mix(Palette.rgb(0xffffff), Palette.rgb(0x000000), 0.5)))
        assertEquals(Palette.rgb(0x112233), Palette.mix(Palette.rgb(0x112233), Palette.rgb(0xffffff), 1.0))
    }

    @Test fun cleanTextAndUnits() {
        assertEquals("ab", cleanText("a\u0000\u001bb", 10))
        assertEquals("abc", cleanText("abcdef", 3))
        assertEquals("0 B", Units.size(0))
        assertEquals("1023 B", Units.size(1023))
        assertEquals("1.0 KB", Units.size(1024))
        assertEquals("1.5 MB", Units.size(1536L * 1024))
        assertEquals("100 MB", Units.size(100L * 1024 * 1024))
        assertEquals("2.0 GB/s", Units.rate(2L * 1024 * 1024 * 1024))
    }

    @Test fun logRedaction() {
        assertNull(LogRedaction.redact("""{"msg":"setup code is ABCD"}""", emptyList()))
        assertNull(LogRedaction.redact("Set-Cookie: weaver_session=x", emptyList()))
        assertNull(LogRedaction.redact("weaver_device=x", emptyList()))
        assertNull(LogRedaction.redact(HostChannel.PREFIX + """{"type":"device_session","token":"x"}""", emptyList()))
        assertNull(LogRedaction.redact(HostChannel.PREFIX + """{"type":"ready"}""", emptyList()))
        assertEquals("job **** done", LogRedaction.redact("job SECRET1 done", listOf("SECRET1", "ab")))
        assertEquals("plain line", LogRedaction.redact("plain line", listOf("ab")))
    }
}
