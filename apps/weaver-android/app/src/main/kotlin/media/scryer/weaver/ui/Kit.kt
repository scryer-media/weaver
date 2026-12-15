// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.ui

import android.content.Context
import android.content.res.ColorStateList
import android.graphics.Canvas
import android.graphics.ColorFilter
import android.graphics.Paint
import android.graphics.PixelFormat
import android.graphics.Typeface
import android.graphics.drawable.Drawable
import android.graphics.drawable.StateListDrawable
import android.text.TextUtils
import android.util.TypedValue
import android.view.Gravity
import android.view.View
import android.view.ViewGroup
import android.widget.FrameLayout
import android.widget.ImageView
import android.widget.LinearLayout
import android.widget.TextView
import androidx.core.content.res.ResourcesCompat
import media.scryer.weaver.R
import media.scryer.weaver.core.Palette

/**
 * The web's parts, drawn natively: square edges, hairlines, no shadows, Sora
 * for titles and Fira Code for everything else. Every size here is the web's
 * pixel value in dp.
 */
class Kit(val context: Context, val palette: Palette, val wide: Boolean) {
    private val density = context.resources.displayMetrics.density

    val sora: Typeface = fonts(context).first
    val fira: Typeface = fonts(context).second

    fun dp(value: Float): Int = (value * density + 0.5f).toInt()
    fun dp(value: Int): Int = dp(value.toFloat())

    /** Horizontal padding of a band or row: 16 on a phone, 24 from the web's `sm` width. */
    val gutter: Int get() = dp(if (wide) 24 else 16)

    fun text(
        value: CharSequence,
        size: Float,
        color: Int,
        weight: Int = 400,
        title: Boolean = false,
        upper: Boolean = false,
        tracking: Float = 0f,
        lines: Int = 0,
    ): TextView = TextView(context).apply {
        text = value
        setTextSize(TypedValue.COMPLEX_UNIT_SP, size)
        setTextColor(color)
        typeface = if (title) sora else fira
        fontVariationSettings = "'wght' $weight"
        isAllCaps = upper
        letterSpacing = tracking
        includeFontPadding = false
        if (lines > 0) {
            maxLines = lines
            ellipsize = TextUtils.TruncateAt.END
        }
    }

    /** Uppercase 10.5 / 600 / 0.14em label, as the web's `Eyebrow`. */
    fun eyebrow(value: CharSequence, rail: Boolean = false): TextView =
        text(value, 10.5f, if (rail) palette.muted else palette.fg, weight = 600, title = true, upper = true, tracking = 0.14f, lines = 1)

    /** The 7px status square. Squares, never circles. */
    fun square(color: Int, size: Int = 7): View = View(context).apply {
        background = Box(color)
        layoutParams = LinearLayout.LayoutParams(dp(size), dp(size)).apply { gravity = Gravity.CENTER_VERTICAL }
    }

    /** The 56px title bar: Sora 15/600 title, a mono note on a wide screen, controls on the right. */
    fun titleBar(title: CharSequence, note: CharSequence?, vararg controls: View): LinearLayout = LinearLayout(context).apply {
        orientation = LinearLayout.HORIZONTAL
        gravity = Gravity.CENTER_VERTICAL
        minimumHeight = dp(56)
        setPadding(gutter, dp(8), gutter, dp(8))
        background = Box(palette.chrome, bottom = palette.lineStrong)
        addView(text(title, 15f, palette.fg, weight = 600, title = true, tracking = -0.01f, lines = 1))
        if (note != null && wide) {
            addView(text(note, 11.5f, palette.muted, lines = 1).apply { setPadding(dp(10), 0, 0, 0) })
        }
        addView(View(context), LinearLayout.LayoutParams(0, 1, 1f))
        for ((index, control) in controls.withIndex()) {
            addView(control, LinearLayout.LayoutParams(ViewGroup.LayoutParams.WRAP_CONTENT, ViewGroup.LayoutParams.WRAP_CONTENT).apply {
                if (index > 0) marginStart = dp(10)
            })
        }
    }

    /** The 34px status bar: mono 11, muted, a square mark ahead of the state. */
    fun statusBar(markColor: Int, state: CharSequence, right: CharSequence?): LinearLayout = LinearLayout(context).apply {
        orientation = LinearLayout.HORIZONTAL
        gravity = Gravity.CENTER_VERTICAL
        minimumHeight = dp(34)
        setPadding(gutter, 0, gutter, 0)
        background = Box(palette.chrome, top = palette.lineStrong)
        addView(square(markColor, 6))
        addView(text(state, 11f, palette.muted, lines = 1).apply { setPadding(dp(7), 0, 0, 0) },
            LinearLayout.LayoutParams(0, ViewGroup.LayoutParams.WRAP_CONTENT, 1f))
        if (right != null) addView(text(right, 11f, palette.muted, lines = 1))
    }

    /** The 30px band that separates every group of rows. */
    fun section(label: CharSequence, note: CharSequence? = null): LinearLayout = LinearLayout(context).apply {
        orientation = LinearLayout.HORIZONTAL
        gravity = Gravity.CENTER_VERTICAL
        minimumHeight = dp(30)
        setPadding(gutter, 0, gutter, 0)
        background = Box(palette.section, bottom = palette.lineStrong)
        addView(eyebrow(label))
        addView(View(context), LinearLayout.LayoutParams(0, 1, 1f))
        if (note != null) addView(text(note, 11f, palette.muted, lines = 1))
    }

    /**
     * A settings row: label and help on the left, the control on the right,
     * hairline beneath, as the web's `FormRow`.
     */
    fun formRow(label: CharSequence, help: CharSequence?, vararg controls: View, lead: View? = null): LinearLayout =
        LinearLayout(context).apply {
            orientation = LinearLayout.HORIZONTAL
            gravity = Gravity.CENTER_VERTICAL
            setPadding(gutter, dp(14), gutter, dp(14))
            background = Box(palette.list, bottom = palette.hairline)
            if (lead != null) {
                addView(lead)
                (lead.layoutParams as? LinearLayout.LayoutParams)?.marginEnd = dp(12)
            }
            val labels = LinearLayout(context).apply {
                orientation = LinearLayout.VERTICAL
                addView(text(label, 13.5f, palette.fg, weight = 500))
                if (help != null) {
                    addView(text(help, 12f, palette.muted).apply {
                        setPadding(0, dp(4), 0, 0)
                        setLineSpacing(0f, 1.3f)
                    })
                }
            }
            addView(labels, LinearLayout.LayoutParams(0, ViewGroup.LayoutParams.WRAP_CONTENT, 1f))
            for (control in controls) {
                addView(control, LinearLayout.LayoutParams(ViewGroup.LayoutParams.WRAP_CONTENT, ViewGroup.LayoutParams.WRAP_CONTENT).apply {
                    marginStart = dp(16)
                })
            }
        }

    /** A key and a mono value, as the web's `KeyValueRow`. */
    fun valueRow(key: CharSequence, value: CharSequence): LinearLayout = LinearLayout(context).apply {
        orientation = LinearLayout.HORIZONTAL
        gravity = Gravity.CENTER_VERTICAL
        setPadding(gutter, dp(11), gutter, dp(11))
        background = Box(palette.list, bottom = palette.hairline)
        addView(text(key, 13f, palette.muted), LinearLayout.LayoutParams(0, ViewGroup.LayoutParams.WRAP_CONTENT, 1f))
        addView(text(value, 12.5f, palette.fg).apply {
            gravity = Gravity.END
            setTextIsSelectable(false)
        })
    }

    fun primaryButton(label: CharSequence, onClick: () -> Unit): TextView = button(label, onClick).apply {
        setTextColor(palette.onAccent)
        background = states(
            normal = Box(palette.accent),
            pressed = Box(Palette.mix(palette.accent, if (palette.dark) 0xffffffff.toInt() else 0xff000000.toInt(), 0.83)),
        )
    }

    fun secondaryButton(label: CharSequence, onClick: () -> Unit): TextView = button(label, onClick).apply {
        setTextColor(palette.fg)
        background = states(
            normal = Box(palette.button, stroke = palette.control),
            pressed = Box(palette.section, stroke = palette.muted),
        )
    }

    fun dangerButton(label: CharSequence, onClick: () -> Unit): TextView = button(label, onClick).apply {
        setTextColor(palette.error)
        val border = Palette.mix(palette.error, palette.app, 0.7)
        background = states(
            normal = Box(palette.button, stroke = border),
            pressed = Box(Palette.mix(palette.error, palette.app, 0.12), stroke = palette.error),
        )
    }

    private fun button(label: CharSequence, onClick: () -> Unit): TextView =
        text(label, 13f, palette.fg, weight = 500, lines = 1).apply {
            gravity = Gravity.CENTER
            minHeight = dp(34)
            minimumHeight = dp(34)
            setPadding(dp(14), 0, dp(14), 0)
            isFocusable = true
            isClickable = true
            setOnClickListener { onClick() }
        }

    /** Square switch with its mono ON/OFF caption, as the web's `Toggle`. */
    fun toggle(checked: Boolean, label: CharSequence, onChange: (Boolean) -> Unit): LinearLayout = LinearLayout(context).apply {
        orientation = LinearLayout.HORIZONTAL
        gravity = Gravity.CENTER_VERTICAL
        isFocusable = true
        isClickable = true
        contentDescription = label
        accessibilityDelegate = SwitchRole(checked)
        setPadding(dp(4), dp(4), dp(4), dp(4))
        background = states(normal = Box(0), pressed = Box(0))
        setOnClickListener { onChange(!checked) }
        addView(text(context.getString(if (checked) R.string.on else R.string.off), 11f,
            if (checked) palette.fg else palette.muted, upper = true, tracking = 0.12f).apply {
            importantForAccessibility = View.IMPORTANT_FOR_ACCESSIBILITY_NO
        })
        val track = FrameLayout(context).apply {
            background = if (checked) Box(Palette.mix(palette.accent, palette.list, 0.18), stroke = palette.accent)
            else Box(palette.button, stroke = palette.control)
            setPadding(dp(2), dp(2), dp(2), dp(2))
            addView(View(context).apply { background = Box(if (checked) palette.accent else palette.muted) },
                FrameLayout.LayoutParams(dp(14), dp(14), if (checked) Gravity.END else Gravity.START))
        }
        addView(track, LinearLayout.LayoutParams(dp(38), dp(20)).apply { marginStart = dp(11) })
    }

    /** The 14px selection square, as the web's `CheckBox`. */
    fun checkBox(checked: Boolean): View = View(context).apply {
        background = if (checked) Box(palette.accent) else Box(0, stroke = palette.muted)
        layoutParams = LinearLayout.LayoutParams(dp(14), dp(14))
        importantForAccessibility = View.IMPORTANT_FOR_ACCESSIBILITY_NO
    }

    /** A flat meter: hairline track, accent fill. */
    fun meter(fraction: Float): View = object : View(context) {
        private val paint = Paint()
        override fun onDraw(canvas: Canvas) {
            paint.color = palette.hairline
            canvas.drawRect(0f, 0f, width.toFloat(), height.toFloat(), paint)
            paint.color = palette.accent
            canvas.drawRect(0f, 0f, width * fraction.coerceIn(0f, 1f), height.toFloat(), paint)
        }
    }.apply { layoutParams = LinearLayout.LayoutParams(ViewGroup.LayoutParams.MATCH_PARENT, dp(4)) }

    fun mark(): ImageView = ImageView(context).apply { setImageResource(R.drawable.brand_mark) }

    fun wordmark(): ImageView = ImageView(context).apply {
        setImageResource(R.drawable.brand_wordmark)
        imageTintList = ColorStateList.valueOf(palette.fg)
    }

    /**
     * Normal, pressed and focused looks. Focus is the web's ring: 2px of the
     * accent around the control. On an accent fill the ring is set off from
     * the fill by a 2px line of the label colour.
     */
    fun states(normal: Box, pressed: Box): StateListDrawable = StateListDrawable().apply {
        val ring = dp(2).toFloat()
        val gap = if (normal.fill == palette.accent) palette.onAccent else null
        addState(
            intArrayOf(android.R.attr.state_focused),
            normal.copy(ring = palette.accent, ringWidth = ring, ringGap = gap),
        )
        addState(intArrayOf(android.R.attr.state_pressed), pressed)
        addState(intArrayOf(), normal)
        setEnterFadeDuration(0)
        setExitFadeDuration(0)
    }

    /** A square fill with optional edge lines and an optional inset ring. */
    data class Box(
        val fill: Int,
        val top: Int? = null,
        val bottom: Int? = null,
        val stroke: Int? = null,
        val ring: Int? = null,
        val ringWidth: Float = 0f,
        val ringGap: Int? = null,
    ) : Drawable() {
        private val paint = Paint()

        override fun draw(canvas: Canvas) {
            val b = bounds
            val line = 1f.coerceAtLeast(b.height() / 10_000f)
            paint.style = Paint.Style.FILL
            if (fill != 0) {
                paint.color = fill
                canvas.drawRect(b, paint)
            }
            stroke?.let { color ->
                paint.color = color
                canvas.drawRect(b.left.toFloat(), b.top.toFloat(), b.right.toFloat(), b.top + line, paint)
                canvas.drawRect(b.left.toFloat(), b.bottom - line, b.right.toFloat(), b.bottom.toFloat(), paint)
                canvas.drawRect(b.left.toFloat(), b.top.toFloat(), b.left + line, b.bottom.toFloat(), paint)
                canvas.drawRect(b.right - line, b.top.toFloat(), b.right.toFloat(), b.bottom.toFloat(), paint)
            }
            top?.let {
                paint.color = it
                canvas.drawRect(b.left.toFloat(), b.top.toFloat(), b.right.toFloat(), b.top + line, paint)
            }
            bottom?.let {
                paint.color = it
                canvas.drawRect(b.left.toFloat(), b.bottom - line, b.right.toFloat(), b.bottom.toFloat(), paint)
            }
            ring?.let { color ->
                paint.style = Paint.Style.STROKE
                paint.strokeWidth = ringWidth
                paint.color = color
                val half = ringWidth / 2
                canvas.drawRect(b.left + half, b.top + half, b.right - half, b.bottom - half, paint)
                ringGap?.let { gap ->
                    paint.color = gap
                    val inner = ringWidth * 1.5f
                    canvas.drawRect(b.left + inner, b.top + inner, b.right - inner, b.bottom - inner, paint)
                }
            }
        }

        override fun setAlpha(alpha: Int) = Unit
        override fun setColorFilter(colorFilter: ColorFilter?) = Unit

        @Deprecated("Deprecated in Java")
        override fun getOpacity(): Int = PixelFormat.TRANSLUCENT
    }

    private class SwitchRole(private val checked: Boolean) : View.AccessibilityDelegate() {
        override fun onInitializeAccessibilityNodeInfo(host: View, info: android.view.accessibility.AccessibilityNodeInfo) {
            super.onInitializeAccessibilityNodeInfo(host, info)
            info.className = "android.widget.Switch"
            info.isCheckable = true
            if (android.os.Build.VERSION.SDK_INT >= android.os.Build.VERSION_CODES.BAKLAVA) {
                info.setChecked(
                    if (checked) android.view.accessibility.AccessibilityNodeInfo.CHECKED_STATE_TRUE
                    else android.view.accessibility.AccessibilityNodeInfo.CHECKED_STATE_FALSE,
                )
            } else {
                @Suppress("DEPRECATION")
                info.isChecked = checked
            }
        }
    }

    companion object {
        private var cached: Pair<Typeface, Typeface>? = null

        private fun fonts(context: Context): Pair<Typeface, Typeface> = cached ?: Pair(
            ResourcesCompat.getFont(context, R.font.sora) ?: Typeface.SANS_SERIF,
            ResourcesCompat.getFont(context, R.font.fira_code) ?: Typeface.MONOSPACE,
        ).also { cached = it }
    }
}
