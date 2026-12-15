// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.ui

import android.app.Dialog
import android.graphics.Color
import android.view.ViewGroup
import android.widget.LinearLayout
import androidx.core.graphics.drawable.toDrawable

/** A square dialog in the web's `Dialog` shape: title band, body, actions. */
object Panel {
    fun show(kit: Kit, title: String, body: String, mono: String?, closeLabel: String): Dialog {
        val c = kit.context
        val p = kit.palette
        val dialog = Dialog(c)
        val content = LinearLayout(c).apply {
            orientation = LinearLayout.VERTICAL
            background = Kit.Box(p.chrome, stroke = p.lineStrong)
            addView(kit.titleBar(title, null))
            addView(kit.text(body, 13f, p.muted).apply {
                setPadding(kit.gutter, kit.dp(16), kit.gutter, 0)
                setLineSpacing(0f, 1.4f)
            })
            if (mono != null) {
                addView(kit.text(mono, 12.5f, p.fg).apply {
                    setPadding(kit.gutter, kit.dp(12), kit.gutter, 0)
                    setTextIsSelectable(true)
                })
            }
            val actions = LinearLayout(c).apply {
                orientation = LinearLayout.HORIZONTAL
                setPadding(kit.gutter, kit.dp(18), kit.gutter, kit.dp(18))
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
