// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.ui

import android.content.Context
import android.graphics.Rect
import android.view.View
import android.view.ViewGroup
import android.widget.LinearLayout
import android.widget.ScrollView
import media.scryer.weaver.BuildConfig
import media.scryer.weaver.R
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
 * The native Device screen: start and stop, storage, start on boot, battery,
 * notifications, server errors and the log, and about.
 */
object DeviceScreen {
    fun build(kit: Kit, state: ServerState, facts: DeviceFacts, actions: DeviceActions): View {
        val context = kit.context
        val p = kit.palette
        val root = LinearLayout(context).apply {
            orientation = LinearLayout.VERTICAL
            setBackgroundColor(p.list)
        }

        val controls = ArrayList<View>()
        if (state.ready && !facts.webViewMissing && !facts.webViewOutdated) {
            controls += kit.primaryButton(context.getString(R.string.action_open_weaver)) { actions.openWeaver() }.key("open")
        }
        root.addView(kit.titleBar(context.getString(R.string.device_title), context.getString(R.string.app_version, BuildConfig.VERSION_NAME), *controls.toTypedArray()))

        val body = LinearLayout(context).apply { orientation = LinearLayout.VERTICAL }
        val scroll = RowScrollView(context).apply {
            isFillViewport = true
            addView(body)
            tag = "scroll"
        }
        root.addView(scroll, LinearLayout.LayoutParams(ViewGroup.LayoutParams.MATCH_PARENT, 0, 1f))

        serverSection(kit, body, state, facts, actions)
        storageSection(kit, body, state, facts, actions)

        body.addView(kit.section(context.getString(R.string.section_network)))
        body.addView(kit.formRow(
            context.getString(R.string.wifi_only),
            null,
            kit.toggle(facts.wifiOnly, context.getString(R.string.wifi_only)) { actions.setWifiOnly(it) }.key("wifi"),
        ))

        body.addView(kit.section(context.getString(R.string.section_start)))
        body.addView(kit.formRow(
            context.getString(R.string.start_on_boot),
            context.getString(R.string.start_on_boot_help),
            kit.toggle(facts.startOnBoot, context.getString(R.string.start_on_boot)) { actions.setStartOnBoot(it) }.key("boot"),
        ))

        body.addView(kit.section(context.getString(R.string.section_battery)))
        val batteryControls = ArrayList<View>()
        batteryControls += kit.text(
            context.getString(if (facts.batteryUnrestricted) R.string.battery_unrestricted else R.string.battery_optimised),
            11f, if (facts.batteryUnrestricted) p.ok else p.warn, upper = true, tracking = 0.12f,
        )
        if (facts.canChangeBattery) batteryControls += kit.secondaryButton(context.getString(R.string.action_change)) { actions.changeBattery() }.key("battery")
        body.addView(kit.formRow(context.getString(R.string.battery), context.getString(R.string.battery_help), *batteryControls.toTypedArray()))
        if (facts.notificationsBlocked) {
            body.addView(kit.formRow(
                context.getString(R.string.notifications),
                context.getString(R.string.notifications_help),
                kit.secondaryButton(context.getString(R.string.action_allow)) { actions.allowNotifications() }.key("notifications"),
            ))
        }

        body.addView(kit.section(context.getString(R.string.section_about)))
        body.addView(kit.valueRow(context.getString(R.string.about_version), BuildConfig.VERSION_NAME))
        body.addView(kit.valueRow(context.getString(R.string.about_webview), facts.webViewVersion ?: context.getString(R.string.about_webview_missing)))
        body.addView(kit.valueRow(context.getString(R.string.about_abi), android.os.Build.SUPPORTED_ABIS.firstOrNull().orEmpty()))
        body.addView(kit.valueRow(context.getString(R.string.about_license), context.getString(R.string.about_license_value)))
        body.addView(View(context), LinearLayout.LayoutParams(1, kit.dp(24)))

        val (mark, word) = stateLook(kit, state)
        root.addView(kit.statusBar(mark, word + " · " + detail(kit, state), null))
        return root
    }

    private fun serverSection(kit: Kit, body: LinearLayout, state: ServerState, facts: DeviceFacts, actions: DeviceActions) {
        val context = kit.context
        val p = kit.palette
        body.addView(kit.section(context.getString(R.string.section_server)))

        val (markColor, word) = stateLook(kit, state)
        val action: View? = when (state.phase) {
            Phase.STOPPED, Phase.FAILED -> kit.primaryButton(context.getString(R.string.action_start)) { actions.start() }.key("start")
            // No stop while starting: on a TV the press that started the server would land on it.
            Phase.RUNNING, Phase.RESTARTING -> kit.dangerButton(context.getString(R.string.action_stop)) { actions.stop() }.key("stop")
            Phase.STARTING, Phase.STOPPING -> null
        }
        val row = kit.formRow(word, detail(kit, state), *listOfNotNull(action).toTypedArray(), lead = kit.square(markColor))
        body.addView(row)

        if (facts.webViewMissing) {
            body.addView(kit.formRow(context.getString(R.string.webview_missing_title), context.getString(R.string.webview_missing_body),
                lead = kit.square(p.warn)))
        } else if (facts.webViewOutdated) {
            body.addView(kit.formRow(context.getString(R.string.webview_outdated_title),
                context.getString(R.string.webview_outdated_body, WebComponent.MIN_VERSION, facts.webViewVersion.orEmpty()),
                lead = kit.square(p.warn)))
        } else if (facts.rendererFailed) {
            body.addView(kit.formRow(context.getString(R.string.renderer_failed), context.getString(R.string.renderer_failed_help),
                lead = kit.square(p.warn)))
        }

        if (state.phase == Phase.FAILED && state.recentLog.isNotEmpty()) {
            val log = kit.text(state.recentLog.joinToString("\n"), 11f, p.muted).apply {
                setPadding(kit.gutter, kit.dp(10), kit.gutter, kit.dp(10))
                setLineSpacing(0f, 1.35f)
                background = Kit.Box(p.app, bottom = p.hairline)
            }
            body.addView(log)
        }

        if (state.setupCode != null) {
            val code = if (facts.showSetupCode) state.setupCode else context.getString(R.string.setup_code_hidden)
            body.addView(kit.formRow(
                context.getString(R.string.setup_code),
                context.getString(R.string.setup_code_help),
                kit.text(code, if (facts.showSetupCode) 18f else 13f, p.fg, weight = 500, tracking = 0.08f),
                kit.secondaryButton(context.getString(if (facts.showSetupCode) R.string.action_hide else R.string.action_show)) {
                    actions.toggleSetupCode()
                }.key("code"),
            ))
        }

        state.origin?.let { body.addView(kit.valueRow(context.getString(R.string.address), it)) }

        body.addView(kit.formRow(
            context.getString(R.string.server_log),
            context.getString(R.string.server_log_help),
            kit.secondaryButton(context.getString(R.string.action_share_log)) { actions.shareLog() }.key("log"),
        ))
    }

    private fun storageSection(kit: Kit, body: LinearLayout, state: ServerState, facts: DeviceFacts, actions: DeviceActions) {
        val context = kit.context
        val p = kit.palette
        val picking = !facts.foldersSeeded
        val note = context.getString(if (picking) R.string.storage_note else R.string.storage_note_volumes)
        body.addView(kit.section(context.getString(R.string.section_storage), note))
        if (!picking) {
            val canOpen = !facts.webViewMissing && !facts.webViewOutdated
            val open = if (state.ready && canOpen) {
                kit.secondaryButton(context.getString(R.string.action_folder_settings)) { actions.openFolderSettings() }.key("folders")
            } else {
                null
            }
            body.addView(kit.formRow(
                context.getString(R.string.storage_folders),
                context.getString(when {
                    open != null -> R.string.storage_folders_help
                    canOpen -> R.string.storage_folders_help_stopped
                    else -> R.string.storage_folders_help_no_interface
                }),
                *listOfNotNull(open).toTypedArray(),
            ))
        }
        val options = facts.storage
        if (options == null) {
            body.addView(kit.formRow(context.getString(R.string.storage_reading), null))
            return
        }
        if (options.isEmpty()) {
            body.addView(kit.formRow(context.getString(R.string.storage_none), context.getString(R.string.storage_none_help)))
        }
        val picked = options.firstOrNull { it.root.path == facts.pickedStorage } ?: options.firstOrNull()
        for ((index, option) in options.withIndex()) {
            val selected = picking && option == picked
            val details = LinearLayout(context).apply {
                orientation = LinearLayout.VERTICAL
                addView(kit.text(context.getString(R.string.storage_free, Units.size(option.freeBytes), Units.size(option.totalBytes)), 12f, p.muted))
                val used = if (option.totalBytes > 0) 1f - option.freeBytes.toFloat() / option.totalBytes else 0f
                addView(kit.meter(used).apply { (layoutParams as LinearLayout.LayoutParams).topMargin = kit.dp(8) })
                addView(kit.text(option.root.path, 11f, p.muted).apply { setPadding(0, kit.dp(6), 0, 0) })
            }
            val row = kit.formRow(
                option.label + if (option.removable) " · " + context.getString(R.string.storage_removable) else "",
                null,
                lead = if (picking) kit.checkBox(selected) else kit.square(p.muted),
            )
            (row.getChildAt(1) as LinearLayout).addView(details.apply { setPadding(0, kit.dp(6), 0, 0) })
            body.addView(row)
            if (!picking) continue
            row.isFocusable = true
            row.isClickable = true
            row.contentDescription = option.label
            row.background = kit.states(
                normal = Kit.Box(if (selected) Palettes.picked(p) else p.list, bottom = p.hairline),
                pressed = Kit.Box(p.section, bottom = p.hairline),
            )
            row.setOnClickListener { actions.pickStorage(option) }
            row.key("storage$index")
        }
    }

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

    fun detail(kit: Kit, state: ServerState): String {
        val c = kit.context
        return when (state.phase) {
            Phase.STOPPED -> c.getString(R.string.detail_stopped)
            Phase.STARTING -> c.getString(R.string.detail_starting)
            Phase.RUNNING -> Notifications.activityText(c, state)
            Phase.STOPPING -> c.getString(R.string.detail_stopping)
            Phase.RESTARTING -> c.getString(R.string.detail_restarting, state.error.orEmpty(), ((state.restartInMs ?: 0) / 1000).toInt())
            Phase.FAILED -> state.error ?: c.getString(R.string.detail_stopped)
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

internal object Palettes {
    /** The web's picked-row ground: 12% accent over the list. */
    fun picked(p: media.scryer.weaver.core.Palette): Int = media.scryer.weaver.core.Palette.mix(p.accent, p.list, 0.12)
}

/** Scrolls a focused control into view with room around it, so its row's text is not left under an edge. */
private class RowScrollView(context: Context) : ScrollView(context) {
    private val room = (56 * resources.displayMetrics.density + 0.5f).toInt()

    override fun computeScrollDeltaToGetChildRectOnScreen(rect: Rect): Int =
        super.computeScrollDeltaToGetChildRectOnScreen(Rect(rect.left, rect.top - room, rect.right, rect.bottom + room))
}
