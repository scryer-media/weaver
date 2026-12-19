// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import java.io.ByteArrayInputStream
import java.io.InputStream
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Test

class LineReaderTest {
    private fun read(input: InputStream, max: Int): List<LineReader.Line> {
        val reader = LineReader(input, max)
        return generateSequence { reader.next() }.toList()
    }

    private fun lines(text: String, max: Int = 16) = read(ByteArrayInputStream(text.toByteArray()), max)

    @Test fun splitsOnNewlinesAndStripsCarriageReturns() {
        assertEquals(listOf("a", "bc", ""), lines("a\r\nbc\n\n").map { it.text })
    }

    @Test fun keepsAFinalUnterminatedLine() {
        assertEquals(listOf("one", "two"), lines("one\ntwo").map { it.text })
        assertEquals(emptyList<LineReader.Line>(), lines(""))
    }

    @Test fun discardsAnOverlongLineAndCarriesOn() {
        val out = lines("short\n" + "x".repeat(40) + "\nafter\n", max = 8)
        assertEquals(listOf(LineReader.Line("short", false), LineReader.Line("", true), LineReader.Line("after", false)), out)
    }

    @Test fun handlesLinesSplitAcrossReads() {
        // One byte per read: every line crosses a buffer boundary.
        val bytes = "first line\nsecond\n".toByteArray()
        val trickle = object : InputStream() {
            var at = 0
            override fun read(): Int = if (at < bytes.size) bytes[at++].toInt() else -1
            override fun read(b: ByteArray, off: Int, len: Int): Int {
                if (at >= bytes.size) return -1
                b[off] = bytes[at++]
                return 1
            }
        }
        assertEquals(listOf("first line", "second"), read(trickle, 64).map { it.text })
    }

    @Test fun decodesUtf8AcrossReads() {
        val out = lines("café ↓\n", max = 64)
        assertEquals("café ↓", out.single().text)
        assertNull(LineReader(ByteArrayInputStream(ByteArray(0)), 4).next())
    }
}
