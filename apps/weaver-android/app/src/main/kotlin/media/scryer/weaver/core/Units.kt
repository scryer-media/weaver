// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import java.util.Locale
import kotlin.math.floor
import kotlin.math.ln
import kotlin.math.pow

/** The web's binary byte formatting: `22.2 GB`, `512 KB/s`. */
object Units {
    private val UNITS = listOf("B", "KB", "MB", "GB", "TB", "PB")

    fun size(bytes: Long): String {
        if (bytes <= 0) return "0 B"
        val index = floor(ln(bytes.toDouble()) / ln(1024.0)).toInt().coerceIn(0, UNITS.size - 1)
        val scaled = bytes / 1024.0.pow(index)
        val digits = if (index == 0 || scaled >= 100) 0 else 1
        return String.format(Locale.ROOT, "%.${digits}f %s", scaled, UNITS[index])
    }

    fun rate(bytesPerSecond: Long): String = size(bytesPerSecond) + "/s"
}
