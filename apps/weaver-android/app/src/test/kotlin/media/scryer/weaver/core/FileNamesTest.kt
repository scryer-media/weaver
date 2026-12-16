// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test

class FileNamesTest {
    @Test fun keepsOnlyTheLastSegment() {
        assertEquals("show.nzb", FileNames.clean("../../etc/show.nzb", "x"))
        assertEquals("show.nzb", FileNames.clean("C:\\Users\\a\\show.nzb", "x"))
    }

    @Test fun dropsControlFormatAndReservedCharacters() {
        assertEquals("a_b_c.torrent", FileNames.clean("a:b*c.torrent", "x"))
        assertEquals("evilgnp.nzb", FileNames.clean("evil\u202Egnp.nzb", "x"))
        assertEquals("ab.nzb", FileNames.clean("a\u0000b\n.nzb", "x"))
        assertEquals("hidden.nzb", FileNames.clean("...hidden.nzb", "x"))
        assertEquals("name", FileNames.clean("name. . ", "x"))
    }

    @Test fun fallsBackWhenNothingIsLeft() {
        assertEquals("download", FileNames.clean(null, "download"))
        assertEquals("download", FileNames.clean("..", "download"))
        assertEquals("download", FileNames.clean("/", "download"))
        assertEquals("download", FileNames.clean("\u0001\u0002", "download"))
    }

    @Test fun boundsLengthAndKeepsTheExtension() {
        val name = FileNames.clean("a".repeat(500) + ".torrent", "x")
        assertEquals(FileNames.MAX_CHARS, name.length)
        assertTrue(name.endsWith(".torrent"))
        val noExt = FileNames.clean("b".repeat(500) + "." + "c".repeat(40), "x")
        assertEquals(FileNames.MAX_CHARS, noExt.length)
    }

    @Test fun kindAndExtension() {
        assertEquals(IncomingKind.NZB, FileNames.kindOf("A.NZB", null))
        assertEquals(IncomingKind.TORRENT, FileNames.kindOf("a.torrent", "application/octet-stream"))
        assertEquals(IncomingKind.TORRENT, FileNames.kindOf("download", "application/x-bittorrent"))
        assertEquals(IncomingKind.NZB, FileNames.kindOf("1234", "application/x-nzb"))
        assertNull(FileNames.kindOf("photo.jpg", "image/jpeg"))
        assertNull(FileNames.kindOf("blob", "application/octet-stream"))
        assertEquals("1234.nzb", FileNames.withExtension("1234", IncomingKind.NZB))
        assertEquals("a.TORRENT", FileNames.withExtension("a.TORRENT", IncomingKind.TORRENT))
        assertTrue(FileNames.withExtension("z".repeat(200), IncomingKind.TORRENT).let { it.length <= FileNames.MAX_CHARS && it.endsWith(".torrent") })
    }

    @Test fun contentMustMatchKind() {
        assertTrue(FileNames.looksLike(IncomingKind.NZB, "<?xml version=\"1.0\"?><nzb/>".toByteArray()))
        assertTrue(FileNames.looksLike(IncomingKind.NZB, byteArrayOf(0xEF.toByte(), 0xBB.toByte(), 0xBF.toByte()) + "\n <nzb/>".toByteArray()))
        assertFalse(FileNames.looksLike(IncomingKind.NZB, "PK\u0003\u0004".toByteArray()))
        assertFalse(FileNames.looksLike(IncomingKind.NZB, "   ".toByteArray()))
        assertTrue(FileNames.looksLike(IncomingKind.TORRENT, "d8:announce".toByteArray()))
        assertFalse(FileNames.looksLike(IncomingKind.TORRENT, "<html>".toByteArray()))
        assertFalse(FileNames.looksLike(IncomingKind.TORRENT, ByteArray(0)))
    }
}
