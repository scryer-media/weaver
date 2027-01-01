// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import java.io.ByteArrayOutputStream
import java.io.IOException
import java.io.InputStream

class TooLargeException(val limit: Long) : IOException("More than $limit bytes")

/** A byte allowance shared by every file of one hand-over. */
class ByteBudget(val limit: Long = DEFAULT_LIMIT) {
    var used: Long = 0
        private set

    /** Reads the whole stream, or throws once the allowance would be passed. */
    fun read(input: InputStream): ByteArray {
        val out = ByteArrayOutputStream()
        val chunk = ByteArray(CHUNK_BYTES)
        while (true) {
            val read = input.read(chunk)
            if (read < 0) break
            if (used + read > limit) throw TooLargeException(limit)
            used += read
            out.write(chunk, 0, read)
        }
        return out.toByteArray()
    }

    companion object {
        const val DEFAULT_LIMIT = 64L * 1024 * 1024

        /** The most one read asks for. */
        const val CHUNK_BYTES = 64 * 1024
    }
}
