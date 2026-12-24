// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.server

import android.content.Context
import android.content.SharedPreferences
import androidx.core.content.edit
import media.scryer.weaver.core.Palette
import org.json.JSONException
import org.json.JSONObject

/** What the app keeps between runs. Nothing secret is stored here. */
class AppSettings(context: Context, private val isTv: Boolean) {
    private val prefs: SharedPreferences = context.getSharedPreferences("weaver", Context.MODE_PRIVATE)

    init {
        // Earlier builds kept a random loopback host here; the host is fixed now.
        if (prefs.contains(KEY_OLD_HOST)) prefs.edit { remove(KEY_OLD_HOST) }
        if (prefs.contains(KEY_OLD_PALETTE)) prefs.edit { remove(KEY_OLD_PALETTE) }
    }

    var startOnBoot: Boolean
        get() = prefs.getBoolean(KEY_START_ON_BOOT, isTv)
        set(value) = prefs.edit { putBoolean(KEY_START_ON_BOOT, value) }

    /** Downloads and uploads wait while the device is off Wi-Fi and Ethernet. */
    var wifiOnly: Boolean
        get() = prefs.getBoolean(KEY_WIFI_ONLY, false)
        set(value) {
            prefs.edit { putBoolean(KEY_WIFI_ONLY, value) }
            onWifiOnlyChanged?.invoke()
        }

    /** Set by the service while it is there. */
    var onWifiOnlyChanged: (() -> Unit)? = null

    /** Set while the person wants the server running; cleared when they stop it. */
    var wantsRunning: Boolean
        get() = prefs.getBoolean(KEY_WANTS_RUNNING, false)
        set(value) = prefs.edit { putBoolean(KEY_WANTS_RUNNING, value) }

    var firstRunDone: Boolean
        get() = prefs.getBoolean(KEY_FIRST_RUN_DONE, false)
        set(value) = prefs.edit { putBoolean(KEY_FIRST_RUN_DONE, value) }

    /** Set at the server's first start, after which its folders come from its own settings. */
    var foldersSeeded: Boolean
        get() = prefs.getBoolean(KEY_FOLDERS_SEEDED, false)
        set(value) = prefs.edit { putBoolean(KEY_FOLDERS_SEEDED, value) }

    var askedForNotifications: Boolean
        get() = prefs.getBoolean(KEY_ASKED_NOTIFICATIONS, false)
        set(value) = prefs.edit { putBoolean(KEY_ASKED_NOTIFICATIONS, value) }

    /** When the app whose pages the web view has kept was installed. */
    var pagesOfInstall: Long
        get() = prefs.getLong(KEY_PAGES_OF_INSTALL, 0)
        set(value) = prefs.edit { putLong(KEY_PAGES_OF_INSTALL, value) }

    /** Absolute path of the media folder picked for downloads, if one was. */
    var storageRoot: String?
        get() = prefs.getString(KEY_STORAGE, null)
        set(value) = prefs.edit { putString(KEY_STORAGE, value) }

    /** The web's last palette while the system was in the given night mode. */
    fun palette(systemNight: Boolean): Palette? = prefs.getString(paletteKey(systemNight), null)?.let(::decodePalette)

    fun setPalette(systemNight: Boolean, palette: Palette) = prefs.edit { putString(paletteKey(systemNight), encodePalette(palette)) }

    private fun paletteKey(systemNight: Boolean) = if (systemNight) KEY_PALETTE_NIGHT else KEY_PALETTE_DAY

    private fun encodePalette(palette: Palette): String {
        val colors = JSONObject()
        for ((key, color) in palette.toMap()) colors.put(key, Palette.toHex(color))
        return JSONObject().put("dark", palette.dark).put("colors", colors).toString()
    }

    private fun decodePalette(text: String): Palette? = try {
        val record = JSONObject(text)
        val colors = record.getJSONObject("colors")
        Palette.fromColors(record.getBoolean("dark"), Palette.KEYS.associateWith { colors.optString(it) })
    } catch (_: JSONException) {
        null
    }

    private companion object {
        const val KEY_OLD_HOST = "host"
        const val KEY_START_ON_BOOT = "start_on_boot"
        const val KEY_WIFI_ONLY = "wifi_only"
        const val KEY_WANTS_RUNNING = "wants_running"
        const val KEY_FIRST_RUN_DONE = "first_run_done"
        const val KEY_FOLDERS_SEEDED = "folders_seeded"
        const val KEY_ASKED_NOTIFICATIONS = "asked_notifications"
        const val KEY_PAGES_OF_INSTALL = "pages_of_install"
        const val KEY_STORAGE = "storage_root"
        const val KEY_OLD_PALETTE = "palette"
        const val KEY_PALETTE_DAY = "palette_day"
        const val KEY_PALETTE_NIGHT = "palette_night"
    }
}
