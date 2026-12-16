// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.ui

import android.app.Dialog
import android.graphics.Color
import android.view.Gravity
import android.view.ViewGroup
import android.widget.LinearLayout
import androidx.core.graphics.drawable.toDrawable

/** A dialog in the web's touch shape: one rounded card with a title, body and actions. */
object Panel {
    fun show(kit: Kit, title: String, body: String, mono: String?, closeLabel: String): Dialog {
        val c = kit.context
        val p = kit.palette
        val dialog = Dialog(c)
        val content = LinearLayout(c).apply {
            orientation = LinearLayout.VERTICAL
            background = Kit.Box(p.card, radius = kit.dp(28).toFloat())
            setPadding(kit.dp(24), kit.dp(24), kit.dp(24), kit.dp(20))
            addView(kit.text(title, 19f, p.fg, weight = 600, title = true))
            addView(kit.text(body, 13f, p.muted).apply {
                setPadding(0, kit.dp(16), 0, 0)
                setLineSpacing(0f, 1.4f)
            })
            if (mono != null) {
                addView(kit.text(mono, 12.5f, p.fg).apply {
                    setPadding(0, kit.dp(12), 0, 0)
                    setTextIsSelectable(true)
                })
            }
            val actions = LinearLayout(c).apply {
                orientation = LinearLayout.HORIZONTAL
                gravity = Gravity.END
                setPadding(0, kit.dp(20), 0, 0)
                addView(kit.primaryButton(closeLabel) { dialog.dismiss() }.key("panel-close"))
            }
            addView(actions)
        }
        dialog.setContentView(content)
        dialog.window?.apply {
            setBackgroundDrawable(Color.TRANSPARENT.toDrawable())
            setDimAmount(0.55f)
            setLayout(kit.dp(520).coerceAtMost((c.resources.displayMetrics.widthPixels * 0.92).toInt()), ViewGroup.LayoutParams.WRAP_CONTENT)
        }
        dialog.show()
        content.findViewWithTag<android.view.View>("focus:panel-close")?.requestFocus()
        return dialog
    }
}
