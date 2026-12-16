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

/** The first screen of a new install: the lockup, where downloads go, and start. */
object FirstRunScreen {
    fun build(kit: Kit, storageLabel: String?, onStart: () -> Unit, onDevice: () -> Unit): View {
        val c = kit.context
        val p = kit.palette
        val column = LinearLayout(c).apply {
            orientation = LinearLayout.VERTICAL
            setPadding(kit.dp(20), kit.dp(32), kit.dp(20), kit.dp(32))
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
        column.addView(lockup, LinearLayout.LayoutParams(ViewGroup.LayoutParams.WRAP_CONTENT, ViewGroup.LayoutParams.WRAP_CONTENT).apply { marginStart = kit.dp(4) })
        column.addView(kit.title(c.getString(R.string.first_run_title)).apply { setPadding(kit.dp(4), kit.dp(36), kit.dp(4), kit.dp(18)) })
        if (storageLabel != null) {
            column.addView(kit.card().apply { addView(kit.row(c.getString(R.string.storage_note), storageLabel)) })
        }
        column.addView(
            kit.buttons(
                kit.primaryButton(c.getString(R.string.action_start_weaver)) { onStart() }.key("first-start"),
                kit.secondaryButton(c.getString(R.string.action_device)) { onDevice() }.key("first-device"),
            ),
            LinearLayout.LayoutParams(ViewGroup.LayoutParams.MATCH_PARENT, ViewGroup.LayoutParams.WRAP_CONTENT).apply { topMargin = kit.dp(18) },
        )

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
