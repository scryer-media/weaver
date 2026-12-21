// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

/**
 * The colours native screens draw with, as the web reports them.
 *
 * The defaults are the WEAVER palette's light and dark pairs from the web's
 * theme, used until the web has said which palette is in force.
 */
data class Palette(
    val dark: Boolean,
    val app: Int,
    val rail: Int,
    val chrome: Int,
    val list: Int,
    val section: Int,
    val hairline: Int,
    val lineStrong: Int,
    val fg: Int,
    val muted: Int,
    val accent: Int,
    val onAccent: Int,
    val ok: Int,
    val warn: Int,
    val error: Int,
) {
    /**
     * Ground of a card, as the web's touch layout draws it: the section's in
     * the dark, near white in the light, and never the page's own ground.
     */
    val card: Int
        get() = when {
            !dark -> mix(rgb(0xffffff), list, 0.6)
            section != app -> section
            else -> mix(fg, app, 0.07)
        }

    /** The hairline between a card's rows. */
    val cardLine: Int get() = mix(fg, card, 0.09)

    /** Outline of a secondary button and of a switch that is off. */
    val control: Int get() = mix(muted, card, 0.6)

    fun toMap(): Map<String, Int> = mapOf(
        "app" to app, "rail" to rail, "chrome" to chrome, "list" to list, "section" to section,
        "hairline" to hairline, "lineStrong" to lineStrong, "fg" to fg, "muted" to muted,
        "accent" to accent, "onAccent" to onAccent, "ok" to ok, "warn" to warn, "error" to error,
    )

    companion object {
        val KEYS = listOf(
            "app", "rail", "chrome", "list", "section", "hairline", "lineStrong",
            "fg", "muted", "accent", "onAccent", "ok", "warn", "error",
        )

        private val BACKGROUNDS = listOf("app", "rail", "chrome", "list", "section")

        val LIGHT = Palette(
            dark = false,
            app = rgb(0xf4f1e8), rail = rgb(0xdedbd0), chrome = rgb(0xeae7dc), list = rgb(0xfaf8f1),
            section = rgb(0xe5e2d7), hairline = rgb(0xc5c2b6), lineStrong = rgb(0xaaa99d),
            fg = rgb(0x22261f), muted = rgb(0x484e43), accent = rgb(0x005e4f), onAccent = rgb(0xffffff),
            ok = rgb(0x005e4f), warn = rgb(0x754c00), error = rgb(0x97302a),
        )

        val DARK = Palette(
            dark = true,
            app = rgb(0x1a1b1e), rail = rgb(0x151619), chrome = rgb(0x1f2024), list = rgb(0x1c1d21),
            section = rgb(0x232429), hairline = rgb(0x26272c), lineStrong = rgb(0x2a2b30),
            fg = rgb(0xecebe6), muted = rgb(0xaba89f), accent = rgb(0x3fb39c), onAccent = rgb(0x10201c),
            ok = rgb(0x3fb39c), warn = rgb(0xd3a43e), error = rgb(0xed8b74),
        )

        fun default(dark: Boolean) = if (dark) DARK else LIGHT

        /**
         * Builds a palette from `#rrggbb` strings; null unless every key is present and valid and
         * text shows on its background. A page drawn without its styles reports black for all.
         */
        fun fromColors(dark: Boolean, colors: Map<String, String>): Palette? {
            val values = HashMap<String, Int>()
            for (key in KEYS) values[key] = parseHex(colors[key] ?: return null) ?: return null
            if (BACKGROUNDS.any { values[it] == values["fg"] }) return null
            return Palette(
                dark, values.getValue("app"), values.getValue("rail"), values.getValue("chrome"),
                values.getValue("list"), values.getValue("section"), values.getValue("hairline"),
                values.getValue("lineStrong"), values.getValue("fg"), values.getValue("muted"),
                values.getValue("accent"), values.getValue("onAccent"), values.getValue("ok"),
                values.getValue("warn"), values.getValue("error"),
            )
        }

        fun parseHex(text: String): Int? {
            if (text.length != 7 || text[0] != '#') return null
            var value = 0
            for (i in 1 until 7) {
                val digit = Character.digit(text[i], 16)
                if (digit < 0) return null
                value = value * 16 + digit
            }
            return rgb(value)
        }

        fun toHex(color: Int): String = "#%06x".format(color and 0xffffff)

        fun rgb(value: Int): Int = (0xff shl 24) or (value and 0xffffff)

        /** `amount` of `a` over `b`, channel by channel. */
        fun mix(a: Int, b: Int, amount: Double): Int {
            fun channel(shift: Int): Int {
                val x = (a shr shift) and 0xff
                val y = (b shr shift) and 0xff
                return (x * amount + y * (1 - amount)).toInt().coerceIn(0, 255)
            }
            return (0xff shl 24) or (channel(16) shl 16) or (channel(8) shl 8) or channel(0)
        }

        /** The same colour at `alpha` (0..1). */
        fun withAlpha(color: Int, alpha: Double): Int =
            ((alpha * 255).toInt().coerceIn(0, 255) shl 24) or (color and 0xffffff)
    }
}
