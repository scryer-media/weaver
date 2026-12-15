// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.ui

import android.content.Context
import android.graphics.Rect
import android.view.Gravity
import android.view.View
import android.view.ViewGroup
import android.widget.FrameLayout
import android.widget.LinearLayout
import android.widget.ScrollView
import media.scryer.weaver.BuildConfig
import media.scryer.weaver.R
import media.scryer.weaver.core.Palette
import media.scryer.weaver.core.Units
import media.scryer.weaver.core.WebComponent
import media.scryer.weaver.server.Notifications
import media.scryer.weaver.server.Phase
import media.scryer.weaver.server.ServerState
import media.scryer.weaver.server.StorageOption

/** What the Device screen shows besides the server state. */
data class DeviceFacts(
    val storage: List<StorageOption>?,
    val pickedStorage: String?,
    val wifiOnly: Boolean,
    val startOnBoot: Boolean,
    val batteryUnrestricted: Boolean,
    val canChangeBattery: Boolean,
    val notificationsBlocked: Boolean,
    val webViewVersion: String?,
    val webViewMissing: Boolean,
    /** There is one, too old to draw the interface. */
    val webViewOutdated: Boolean,
    /** The page kept crashing; the person may retry with "Open Weaver". */
    val rendererFailed: Boolean,
    val showSetupCode: Boolean,
    val firstRunDone: Boolean,
    /** The server has started once, so its folders are set and the picker no longer applies. */
    val foldersSeeded: Boolean,
)

/** The actions the Device screen's controls take. */
interface DeviceActions {
    fun start()
    fun stop()
    fun openWeaver()
    fun shareLog()
    fun toggleSetupCode()
    fun pickStorage(option: StorageOption)
    fun openFolderSettings()
    fun setWifiOnly(enabled: Boolean)
    fun setStartOnBoot(enabled: Boolean)
    fun changeBattery()
    fun allowNotifications()
}

/**
 * The native Device screen: the server's state with start and stop, then
 * storage, network, running in the background, and about.
 */
object DeviceScreen {
    fun build(kit: Kit, state: ServerState, facts: DeviceFacts, actions: DeviceActions): View {
        val context = kit.context
        val p = kit.palette
        val body = LinearLayout(context).apply {
            orientation = LinearLayout.VERTICAL
            setPadding(kit.margin, kit.dp(20), kit.margin, kit.dp(24))
            addView(kit.title(context.getString(R.string.device_title)).apply { setPadding(kit.dp(4), 0, kit.dp(4), kit.dp(16)) })
        }

        body.addView(statusCard(kit, state, facts, actions))
        body.addView(serverCard(kit, state, facts, actions), spaced(kit))
        storageCard(kit, body, state, facts, actions)

        body.addView(kit.heading(context.getString(R.string.section_network)))
        body.addView(kit.card().apply {
            addView(kit.switchRow(context.getString(R.string.wifi_only), facts.wifiOnly) { actions.setWifiOnly(it) }.key("wifi"))
        })

        body.addView(kit.heading(context.getString(R.string.section_background)))
        body.addView(kit.card().apply {
            addView(kit.switchRow(context.getString(R.string.start_on_boot), facts.startOnBoot) { actions.setStartOnBoot(it) }.key("boot"))
            val change = if (facts.canChangeBattery) {
                kit.secondaryButton(context.getString(R.string.action_change)) { actions.changeBattery() }.key("battery")
            } else {
                null
            }
            addView(kit.row(
                context.getString(R.string.battery),
                context.getString(if (facts.batteryUnrestricted) R.string.battery_unrestricted else R.string.battery_optimised),
                *listOfNotNull(change).toTypedArray(),
                valueColor = if (facts.batteryUnrestricted) p.ok else p.warn,
            ))
            if (facts.notificationsBlocked) {
                addView(kit.row(
                    context.getString(R.string.notifications),
                    context.getString(R.string.off),
                    kit.secondaryButton(context.getString(R.string.action_allow)) { actions.allowNotifications() }.key("notifications"),
                    valueColor = p.warn,
                ))
            }
        })

        body.addView(kit.heading(context.getString(R.string.section_about)))
        body.addView(kit.card().apply {
            addView(kit.row(context.getString(R.string.about_version), BuildConfig.VERSION_NAME))
            addView(kit.row(context.getString(R.string.about_webview), facts.webViewVersion ?: context.getString(R.string.about_webview_missing)))
            addView(kit.row(context.getString(R.string.about_abi), android.os.Build.SUPPORTED_ABIS.firstOrNull().orEmpty()))
            addView(kit.row(context.getString(R.string.about_license), context.getString(R.string.about_license_value)))
        })

        return RowScrollView(context).apply {
            isFillViewport = true
            setBackgroundColor(p.app)
            addView(Column(context).apply { addView(body) })
            tag = "scroll"
        }
    }

    /** The mark, the state and what it is doing, with the buttons that change it. */
    private fun statusCard(kit: Kit, state: ServerState, facts: DeviceFacts, actions: DeviceActions): View {
        val context = kit.context
        val p = kit.palette
        val (markColor, word) = stateLook(kit, state)
        val words = LinearLayout(context).apply {
            orientation = LinearLayout.VERTICAL
            addView(LinearLayout(context).apply {
                orientation = LinearLayout.HORIZONTAL
                gravity = Gravity.CENTER_VERTICAL
                addView(kit.square(markColor, 8))
                addView(kit.text(word, 16f, p.fg, weight = 600).apply { setPadding(kit.dp(9), 0, 0, 0) })
            })
            detail(kit, state)?.let {
                addView(kit.text(it, 13f, p.muted).apply {
                    setPadding(0, kit.dp(6), 0, 0)
                    setLineSpacing(0f, 1.25f)
                })
            }
        }
        val buttons = ArrayList<View>()
        if (state.ready && !facts.webViewMissing && !facts.webViewOutdated) {
            buttons += kit.primaryButton(context.getString(R.string.action_open_weaver)) { actions.openWeaver() }.key("open")
        }
        when (state.phase) {
            Phase.STOPPED, Phase.FAILED -> buttons += kit.primaryButton(context.getString(R.string.action_start)) { actions.start() }.key("start")
            // No stop while starting: on a TV the press that started the server would land on it.
            Phase.RUNNING, Phase.RESTARTING -> buttons += kit.dangerButton(context.getString(R.string.action_stop)) { actions.stop() }.key("stop")
            Phase.STARTING, Phase.STOPPING -> Unit
        }
        return kit.card().apply {
            showDividers = LinearLayout.SHOW_DIVIDER_NONE
            setPadding(kit.inset, kit.dp(18), kit.inset, kit.dp(16))
            addView(LinearLayout(context).apply {
                orientation = LinearLayout.HORIZONTAL
                gravity = Gravity.CENTER_VERTICAL
                addView(kit.mark().apply { importantForAccessibility = View.IMPORTANT_FOR_ACCESSIBILITY_NO }, LinearLayout.LayoutParams(kit.dp(42), kit.dp(28)))
                addView(words, LinearLayout.LayoutParams(0, ViewGroup.LayoutParams.WRAP_CONTENT, 1f).apply { marginStart = kit.dp(14) })
            })
            if (buttons.isNotEmpty()) addView(kit.buttons(*buttons.toTypedArray()), spaced(kit, 16))
        }
    }

    /** What is wrong with the interface, and the server's own rows. */
    private fun serverCard(kit: Kit, state: ServerState, facts: DeviceFacts, actions: DeviceActions): View {
        val context = kit.context
        val p = kit.palette
        return kit.card().apply {
            if (facts.webViewMissing) {
                addView(kit.row(context.getString(R.string.webview_missing_title), context.getString(R.string.webview_missing_body), lead = kit.square(p.warn)))
            } else if (facts.webViewOutdated) {
                addView(kit.row(context.getString(R.string.webview_outdated_title),
                    context.getString(R.string.webview_outdated_body, WebComponent.MIN_VERSION, facts.webViewVersion.orEmpty()),
                    lead = kit.square(p.warn)))
            } else if (facts.rendererFailed) {
                addView(kit.row(context.getString(R.string.renderer_failed), context.getString(R.string.renderer_failed_help), lead = kit.square(p.warn)))
            }
            if (state.phase == Phase.FAILED && state.recentLog.isNotEmpty()) {
                addView(kit.text(state.recentLog.joinToString("\n"), 11f, p.muted).apply {
                    setPadding(kit.inset, kit.dp(14), kit.inset, kit.dp(14))
                    setLineSpacing(0f, 1.35f)
                })
            }
            if (state.setupCode != null) {
                addView(kit.row(
                    context.getString(R.string.setup_code),
                    if (facts.showSetupCode) state.setupCode else context.getString(R.string.setup_code_hidden),
                    kit.secondaryButton(context.getString(if (facts.showSetupCode) R.string.action_hide else R.string.action_show)) {
                        actions.toggleSetupCode()
                    }.key("code"),
                    valueColor = if (facts.showSetupCode) p.fg else p.muted,
                ))
            }
            state.origin?.let { addView(kit.row(context.getString(R.string.address), it)) }
            addView(kit.row(
                context.getString(R.string.server_log),
                null,
                kit.secondaryButton(context.getString(R.string.action_share_log)) { actions.shareLog() }.key("log"),
            ))
        }
    }

    private fun storageCard(kit: Kit, body: LinearLayout, state: ServerState, facts: DeviceFacts, actions: DeviceActions) {
        val context = kit.context
        val p = kit.palette
        val picking = !facts.foldersSeeded
        body.addView(kit.heading(context.getString(if (picking) R.string.storage_note else R.string.section_storage)))
        val card = kit.card()
        body.addView(card)
        val options = facts.storage
        if (options == null) {
            card.addView(kit.row(context.getString(R.string.storage_reading), null))
            return
        }
        if (options.isEmpty()) card.addView(kit.row(context.getString(R.string.storage_none), null))
        val picked = options.firstOrNull { it.root.path == facts.pickedStorage } ?: options.firstOrNull()
        for ((index, option) in options.withIndex()) {
            val selected = picking && option == picked
            val row = kit.row(
                option.label + if (option.removable) " · " + context.getString(R.string.storage_removable) else "",
                context.getString(R.string.storage_free, Units.size(option.freeBytes), Units.size(option.totalBytes)),
                lead = if (picking) kit.checkBox(selected) else null,
            )
            val used = if (option.totalBytes > 0) 1f - option.freeBytes.toFloat() / option.totalBytes else 0f
            (row.getChildAt(row.childCount - 1) as LinearLayout).apply {
                addView(kit.meter(used).apply { (layoutParams as LinearLayout.LayoutParams).topMargin = kit.dp(10) })
                addView(kit.text(option.root.path, 11f, p.muted).apply { setPadding(0, kit.dp(8), 0, 0) })
            }
            card.addView(row)
            if (!picking) continue
            kit.pressable(row, fill = if (selected) Palette.mix(p.accent, p.card, 0.1) else 0) { actions.pickStorage(option) }
            row.contentDescription = option.label
            row.key("storage$index")
        }
        // Once the server has set its folders they are changed in its own settings.
        if (!picking && state.ready && !facts.webViewMissing && !facts.webViewOutdated) {
            card.addView(kit.row(
                context.getString(R.string.storage_folders),
                null,
                kit.secondaryButton(context.getString(R.string.action_change)) { actions.openFolderSettings() }.key("folders"),
            ))
        }
    }

    private fun spaced(kit: Kit, top: Int = 12) =
        LinearLayout.LayoutParams(ViewGroup.LayoutParams.MATCH_PARENT, ViewGroup.LayoutParams.WRAP_CONTENT).apply { topMargin = kit.dp(top) }

    private fun stateLook(kit: Kit, state: ServerState): Pair<Int, String> {
        val c = kit.context
        val p = kit.palette
        return when (state.phase) {
            Phase.STOPPED -> p.muted to c.getString(R.string.state_stopped)
            Phase.STARTING -> p.warn to c.getString(R.string.state_starting)
            Phase.RUNNING -> (if (state.activity?.paused == true || state.offWifi) p.warn else p.ok) to c.getString(R.string.state_running)
            Phase.STOPPING -> p.warn to c.getString(R.string.state_stopping)
            Phase.RESTARTING -> p.warn to c.getString(R.string.state_restarting)
            Phase.FAILED -> p.error to c.getString(R.string.state_failed)
        }
    }

    /** What the state alone does not say: what it is doing, or what went wrong. */
    private fun detail(kit: Kit, state: ServerState): String? {
        val c = kit.context
        return when (state.phase) {
            Phase.RUNNING -> Notifications.activityText(c, state)
            Phase.RESTARTING -> c.getString(R.string.detail_restarting, state.error.orEmpty(), ((state.restartInMs ?: 0) / 1000).toInt())
            Phase.FAILED -> state.error
            Phase.STOPPED, Phase.STARTING, Phase.STOPPING -> null
        }
    }
}

/** Tags a focusable view with a stable key, so focus survives a rebuild. */
fun <T : View> T.key(name: String): T = apply { tag = "focus:$name" }

/** Restores focus to the view carrying the same key, if the new tree has one. */
fun restoreFocus(root: View, key: String?): Boolean {
    if (key == null) return false
    val target = root.findViewWithTag<View>(key) ?: return false
    return target.requestFocus()
}

fun focusedKey(root: View): String? {
    val focused = root.findFocus() ?: return null
    var view: View? = focused
    while (view != null) {
        (view.tag as? String)?.takeIf { it.startsWith("focus:") }?.let { return it }
        view = view.parent as? View
    }
    return null
}

/** Centres its one child and keeps it to a readable width. */
private class Column(context: Context) : FrameLayout(context) {
    private val widest = (720 * resources.displayMetrics.density + 0.5f).toInt()

    override fun addView(child: View) =
        addView(child, LayoutParams(ViewGroup.LayoutParams.MATCH_PARENT, ViewGroup.LayoutParams.WRAP_CONTENT, Gravity.CENTER_HORIZONTAL))

    override fun onMeasure(widthMeasureSpec: Int, heightMeasureSpec: Int) {
        val spare = ((MeasureSpec.getSize(widthMeasureSpec) - widest) / 2).coerceAtLeast(0)
        setPadding(spare, 0, spare, 0)
        super.onMeasure(widthMeasureSpec, heightMeasureSpec)
    }
}

/** Scrolls a focused control into view with room around it, so its row's text is not left under an edge. */
private class RowScrollView(context: Context) : ScrollView(context) {
    private val room = (56 * resources.displayMetrics.density + 0.5f).toInt()

    override fun computeScrollDeltaToGetChildRectOnScreen(rect: Rect): Int =
        super.computeScrollDeltaToGetChildRectOnScreen(Rect(rect.left, rect.top - room, rect.right, rect.bottom + room))
}
