// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.ui

import android.view.Gravity
import android.view.View
import android.view.ViewGroup
import android.widget.FrameLayout
import android.widget.LinearLayout
import android.widget.ScrollView
import media.scryer.weaver.R

/**
 * The first screen of a new install, in the web setup page's frame: the
 * lockup, an eyebrow, a title, one paragraph, and the action.
 */
object FirstRunScreen {
    fun build(kit: Kit, storageLabel: String?, onStart: () -> Unit, onDevice: () -> Unit): View {
        val c = kit.context
        val p = kit.palette
        val column = LinearLayout(c).apply {
            orientation = LinearLayout.VERTICAL
            setPadding(kit.dp(24), kit.dp(32), kit.dp(24), kit.dp(32))
        }
        val lockup = LinearLayout(c).apply {
            orientation = LinearLayout.HORIZONTAL
            gravity = Gravity.CENTER_VERTICAL
            importantForAccessibility = View.IMPORTANT_FOR_ACCESSIBILITY_YES
            contentDescription = c.getString(R.string.app_name)
            addView(kit.mark().apply { importantForAccessibility = View.IMPORTANT_FOR_ACCESSIBILITY_NO }, LinearLayout.LayoutParams(kit.dp(33), kit.dp(22)))
            addView(kit.wordmark().apply { importantForAccessibility = View.IMPORTANT_FOR_ACCESSIBILITY_NO },
                LinearLayout.LayoutParams(kit.dp(108), kit.dp(15)).apply { marginStart = kit.dp(9) })
        }
        column.addView(lockup)
        column.addView(kit.eyebrow(c.getString(R.string.first_run_eyebrow)).apply { setPadding(0, kit.dp(36), 0, 0) })
        column.addView(kit.text(c.getString(R.string.first_run_title), 22f, p.fg, weight = 600, title = true, tracking = -0.01f).apply {
            setPadding(0, kit.dp(10), 0, 0)
        })
        column.addView(kit.text(c.getString(R.string.first_run_body), 13f, p.muted).apply {
            setPadding(0, kit.dp(12), 0, 0)
            setLineSpacing(0f, 1.45f)
        })
        if (storageLabel != null) {
            val row = LinearLayout(c).apply {
                orientation = LinearLayout.HORIZONTAL
                gravity = Gravity.CENTER_VERTICAL
                setPadding(0, kit.dp(18), 0, 0)
                addView(kit.square(p.accent))
                addView(kit.text(c.getString(R.string.first_run_storage, storageLabel), 12f, p.fg).apply { setPadding(kit.dp(9), 0, 0, 0) })
            }
            column.addView(row)
        }
        val actions = LinearLayout(c).apply {
            orientation = LinearLayout.HORIZONTAL
            setPadding(0, kit.dp(28), 0, 0)
            addView(kit.primaryButton(c.getString(R.string.action_start_weaver)) { onStart() }.key("first-start"))
            addView(kit.secondaryButton(c.getString(R.string.action_device)) { onDevice() }.key("first-device"),
                LinearLayout.LayoutParams(ViewGroup.LayoutParams.WRAP_CONTENT, ViewGroup.LayoutParams.WRAP_CONTENT).apply { marginStart = kit.dp(10) })
        }
        column.addView(actions)

        val frame = FrameLayout(c).apply {
            addView(column, FrameLayout.LayoutParams(kit.dp(460).coerceAtMost(c.resources.displayMetrics.widthPixels),
                ViewGroup.LayoutParams.WRAP_CONTENT, Gravity.CENTER))
        }
        return ScrollView(c).apply {
            isFillViewport = true
            setBackgroundColor(p.app)
            addView(frame, ViewGroup.LayoutParams(ViewGroup.LayoutParams.MATCH_PARENT, ViewGroup.LayoutParams.MATCH_PARENT))
        }
    }
}
