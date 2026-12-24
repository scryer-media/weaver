// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.ui

import android.content.Context
import android.content.res.ColorStateList
import android.graphics.Canvas
import android.graphics.ColorFilter
import android.graphics.Paint
import android.graphics.PixelFormat
import android.graphics.RectF
import android.graphics.Typeface
import android.graphics.drawable.ColorDrawable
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
 * The web's touch parts, drawn natively: rounded cards on the page's ground,
 * square marks and meters, no shadows, Sora for titles and Fira Code for
 * everything else. Every size here is the web's pixel value in dp.
 */
class Kit(val context: Context, val palette: Palette, val wide: Boolean, val tv: Boolean) {
    private val density = context.resources.displayMetrics.density

    val sora: Typeface = fonts(context).first
    val fira: Typeface = fonts(context).second

    fun dp(value: Float): Int = (value * density + 0.5f).toInt()
    fun dp(value: Int): Int = dp(value.toFloat())

    /** From a card's edge to the screen's: 12 on a phone, 24 from the web's `sm` width. */
    val margin: Int get() = if (tv) safe(context.resources.displayMetrics.widthPixels) else dp(if (wide) 24 else 12)

    /** From a TV's upper and lower edges to what is read; grounds run on to them. */
    val tvMarginY: Int get() = safe(context.resources.displayMetrics.heightPixels)

    /** The part of an edge a TV may crop, as the web's `--wv-safe-x` and `--wv-safe-y`. */
    private fun safe(length: Int): Int = (length * 0.025f + 0.5f).toInt()

    /** From a card's edge to what is in it. */
    val inset: Int get() = dp(16)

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

    /** The 7px status square. Squares, never circles. */
    fun square(color: Int, size: Int = 7): View = View(context).apply {
        background = Box(color)
        layoutParams = LinearLayout.LayoutParams(dp(size), dp(size)).apply { gravity = Gravity.CENTER_VERTICAL }
    }

    /** The screen's title, on the page's ground: on a TV as large as the page's own. */
    fun title(value: CharSequence): TextView = text(value, if (tv) 27f else 24f, palette.fg, weight = 600, title = true, tracking = -0.01f).apply {
        isAccessibilityHeading = true
    }

    /** The uppercase label above a group's card. */
    fun heading(label: CharSequence): TextView =
        text(label, 11.5f, palette.muted, weight = 600, title = true, upper = true, tracking = 0.1f, lines = 1).apply {
            isAccessibilityHeading = true
            setPadding(inset, dp(22), inset, dp(10))
        }

    /** A rounded card that parts its rows with a hairline. */
    fun card(): LinearLayout = LinearLayout(context).apply {
        orientation = LinearLayout.VERTICAL
        background = Box(palette.card, radius = dp(18).toFloat())
        showDividers = LinearLayout.SHOW_DIVIDER_MIDDLE
        dividerDrawable = Line(palette.cardLine, dp(1))
    }

    /** A settings row: a label with its value beneath, and the control on the right. */
    fun row(label: CharSequence, value: CharSequence?, vararg controls: View, lead: View? = null, valueColor: Int = palette.muted): LinearLayout =
        LinearLayout(context).apply {
            orientation = LinearLayout.HORIZONTAL
            gravity = Gravity.CENTER_VERTICAL
            minimumHeight = dp(60)
            setPadding(inset, dp(10), inset, dp(10))
            if (lead != null) {
                addView(lead)
                (lead.layoutParams as? LinearLayout.LayoutParams)?.marginEnd = dp(12)
            }
            val labels = LinearLayout(context).apply {
                orientation = LinearLayout.VERTICAL
                addView(text(label, 15f, palette.fg, weight = 500))
                if (!value.isNullOrEmpty()) {
                    addView(text(value, 12.5f, valueColor).apply {
                        setPadding(0, dp(5), 0, 0)
                        setLineSpacing(0f, 1.25f)
                    })
                }
            }
            addView(labels, LinearLayout.LayoutParams(0, ViewGroup.LayoutParams.WRAP_CONTENT, 1f))
            for (control in controls) {
                addView(control, LinearLayout.LayoutParams(ViewGroup.LayoutParams.WRAP_CONTENT, ViewGroup.LayoutParams.WRAP_CONTENT).apply {
                    marginStart = dp(12)
                })
            }
        }

    /** Makes a whole row take the press and the focus. */
    fun pressable(row: LinearLayout, fill: Int = 0, onClick: () -> Unit): LinearLayout = row.apply {
        isFocusable = true
        isClickable = true
        val radius = dp(18).toFloat()
        background = states(Box(fill, radius = radius), Box(palette.hairline, radius = radius))
        setOnClickListener { onClick() }
    }

    /** A row that is a switch: pressing anywhere on it changes it. */
    fun switchRow(label: CharSequence, checked: Boolean, onChange: (Boolean) -> Unit): LinearLayout =
        pressable(row(label, null, switch(checked))) { onChange(!checked) }.apply {
            contentDescription = label
            accessibilityDelegate = SwitchRole(checked)
        }

    /** Two or fewer buttons that share the width. */
    fun buttons(vararg views: View): LinearLayout = LinearLayout(context).apply {
        orientation = LinearLayout.HORIZONTAL
        for ((index, view) in views.withIndex()) {
            addView(view, LinearLayout.LayoutParams(0, ViewGroup.LayoutParams.WRAP_CONTENT, 1f).apply {
                if (index > 0) marginStart = dp(10)
            })
        }
    }

    fun primaryButton(label: CharSequence, onClick: () -> Unit): TextView = button(label, onClick).apply {
        setTextColor(palette.onAccent)
        background = states(
            normal = box(palette.accent),
            pressed = box(Palette.mix(palette.accent, if (palette.dark) 0xffffffff.toInt() else 0xff000000.toInt(), 0.83)),
        )
    }

    fun secondaryButton(label: CharSequence, onClick: () -> Unit): TextView = button(label, onClick).apply {
        setTextColor(palette.fg)
        background = states(
            normal = box(0, stroke = palette.control),
            pressed = box(palette.hairline, stroke = palette.muted),
        )
    }

    fun dangerButton(label: CharSequence, onClick: () -> Unit): TextView = button(label, onClick).apply {
        setTextColor(palette.error)
        val border = Palette.mix(palette.error, palette.app, 0.7)
        background = states(
            normal = box(0, stroke = border),
            pressed = box(Palette.mix(palette.error, palette.card, 0.12), stroke = palette.error),
        )
    }

    /** A button's ground: 16 of radius and a 1.5 outline. */
    private fun box(fill: Int, stroke: Int? = null) =
        Box(fill, stroke = stroke, radius = dp(16).toFloat(), strokeWidth = dp(1.5f).toFloat())

    private fun button(label: CharSequence, onClick: () -> Unit): TextView =
        text(label, 14f, palette.fg, weight = 500, lines = 1).apply {
            gravity = Gravity.CENTER
            minHeight = dp(46)
            minimumHeight = dp(46)
            setPadding(dp(14), 0, dp(14), 0)
            isFocusable = true
            isClickable = true
            setOnClickListener { onClick() }
        }

    /** The switch's drawing; its row takes the press. */
    private fun switch(checked: Boolean): View = FrameLayout(context).apply {
        val round = dp(13).toFloat()
        background = if (checked) Box(palette.accent, radius = round)
        else Box(0, stroke = palette.control, radius = round, strokeWidth = dp(1.5f).toFloat())
        val knob = dp(if (checked) 18 else 14)
        minimumWidth = dp(44)
        minimumHeight = dp(26)
        addView(
            View(context).apply { background = Box(if (checked) palette.onAccent else palette.muted, radius = knob / 2f) },
            FrameLayout.LayoutParams(knob, knob, Gravity.CENTER_VERTICAL or if (checked) Gravity.END else Gravity.START).apply {
                marginStart = dp(6)
                marginEnd = dp(4)
            },
        )
    }

    /** The 22px selection mark, as the web's touch `CheckBox`. */
    fun checkBox(checked: Boolean): View = View(context).apply {
        val radius = dp(7).toFloat()
        background = if (checked) Box(palette.accent, radius = radius)
        else Box(0, stroke = palette.muted, radius = radius, strokeWidth = dp(1.5f).toFloat())
        layoutParams = LinearLayout.LayoutParams(dp(22), dp(22))
        importantForAccessibility = View.IMPORTANT_FOR_ACCESSIBILITY_NO
    }

    /** A flat meter: hairline track, accent fill. */
    fun meter(fraction: Float): View = object : View(context) {
        private val paint = Paint()
        override fun onDraw(canvas: Canvas) {
            paint.color = palette.cardLine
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

    /** A fill with round corners, an optional outline and an optional inset ring. */
    data class Box(
        val fill: Int,
        val stroke: Int? = null,
        val radius: Float = 0f,
        val strokeWidth: Float = 1f,
        val ring: Int? = null,
        val ringWidth: Float = 0f,
        val ringGap: Int? = null,
    ) : Drawable() {
        private val paint = Paint(Paint.ANTI_ALIAS_FLAG)

        override fun draw(canvas: Canvas) {
            if (fill != 0) {
                paint.style = Paint.Style.FILL
                paint.color = fill
                canvas.drawRoundRect(RectF(bounds), radius, radius, paint)
            }
            paint.style = Paint.Style.STROKE
            stroke?.let { line(canvas, it, strokeWidth, strokeWidth / 2) }
            ring?.let { color ->
                line(canvas, color, ringWidth, ringWidth / 2)
                ringGap?.let { line(canvas, it, ringWidth, ringWidth * 1.5f) }
            }
        }

        /** An outline whose middle runs `inner` inside the edge. */
        private fun line(canvas: Canvas, color: Int, width: Float, inner: Float) {
            paint.color = color
            paint.strokeWidth = width
            val corner = (radius - inner).coerceAtLeast(0f)
            canvas.drawRoundRect(RectF(bounds).apply { inset(inner, inner) }, corner, corner, paint)
        }

        override fun setAlpha(alpha: Int) = Unit
        override fun setColorFilter(colorFilter: ColorFilter?) = Unit

        @Deprecated("Deprecated in Java")
        override fun getOpacity(): Int = PixelFormat.TRANSLUCENT
    }

    /** The hairline between a card's rows. */
    private class Line(color: Int, private val thickness: Int) : ColorDrawable(color) {
        override fun getIntrinsicHeight(): Int = thickness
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
