// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.ui

import android.view.Gravity
import android.view.View
import android.view.ViewGroup
import android.widget.LinearLayout
import android.widget.ScrollView
import media.scryer.weaver.BuildConfig
import media.scryer.weaver.R
import media.scryer.weaver.core.Palette
import media.scryer.weaver.core.Units
import media.scryer.weaver.server.StorageOption

/**
 * The first screen of a new install on a TV: where downloads go, and start.
 * The window already keeps clear of the edges a TV may crop.
 */
object TvFirstRunScreen {
    fun build(kit: Kit, options: List<StorageOption>?, picked: StorageOption?, onPick: (StorageOption) -> Unit, onStart: () -> Unit): View {
        val c = kit.context
        val p = kit.palette
        val wrap = ViewGroup.LayoutParams.WRAP_CONTENT
        val fill = ViewGroup.LayoutParams.MATCH_PARENT
        val header = LinearLayout(c).apply {
            orientation = LinearLayout.HORIZONTAL
            addView(kit.text(c.getString(R.string.app_name), 30f, p.fg, weight = 600, title = true).apply { isAccessibilityHeading = true },
                LinearLayout.LayoutParams(0, wrap, 1f))
            addView(kit.text(BuildConfig.VERSION_NAME, 13.5f, p.muted), LinearLayout.LayoutParams(wrap, wrap))
        }
        val card = kit.card()
        when {
            options == null -> card.addView(kit.row(c.getString(R.string.storage_reading), null))
            options.isEmpty() -> card.addView(kit.row(c.getString(R.string.storage_none), null))
            else -> for ((index, option) in options.withIndex()) {
                card.addView(volume(kit, option, option == picked) { onPick(option) }.key("storage$index"))
            }
        }
        val list = ScrollView(c).apply {
            tag = "scroll"
            addView(card, ViewGroup.LayoutParams(fill, wrap))
        }
        val start = kit.primaryButton(c.getString(R.string.action_start)) { onStart() }.key("first-start")
        return LinearLayout(c).apply {
            orientation = LinearLayout.VERTICAL
            setBackgroundColor(p.app)
            setPadding(kit.dp(6), kit.dp(3), kit.dp(6), kit.dp(6))
            addView(header)
            addView(kit.text(c.getString(R.string.first_run_downloads), 12f, p.muted), LinearLayout.LayoutParams(wrap, wrap).apply {
                topMargin = kit.dp(18)
                bottomMargin = kit.dp(6)
            })
            addView(list, LinearLayout.LayoutParams(fill, 0, 1f))
            addView(start, LinearLayout.LayoutParams(wrap, wrap).apply { topMargin = kit.dp(18) })
        }
    }

    /** A volume and its free space on one line; the one in use is tinted. */
    private fun volume(kit: Kit, option: StorageOption, selected: Boolean, onPick: () -> Unit): LinearLayout {
        val c = kit.context
        val p = kit.palette
        val row = LinearLayout(c).apply {
            orientation = LinearLayout.HORIZONTAL
            gravity = Gravity.CENTER_VERTICAL
            minimumHeight = kit.dp(51)
            setPadding(kit.dp(21), 0, kit.dp(21), 0)
            addView(kit.text(option.label, 15f, p.fg, lines = 1), LinearLayout.LayoutParams(0, ViewGroup.LayoutParams.WRAP_CONTENT, 3f))
            addView(kit.text(c.getString(R.string.first_run_free, Units.size(option.freeBytes)), 15f, p.muted, lines = 1),
                LinearLayout.LayoutParams(0, ViewGroup.LayoutParams.WRAP_CONTENT, 1.5f).apply { marginStart = kit.dp(18) })
        }
        kit.pressable(row, fill = if (selected) Palette.mix(p.accent, p.card, 0.1) else 0) { onPick() }
        row.isSelected = selected
        return row
    }
}
