// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver

import android.app.Application
import android.app.UiModeManager
import android.content.Context
import android.content.pm.PackageManager
import android.content.res.Configuration
import media.scryer.weaver.core.InboundReads
import media.scryer.weaver.server.AppSettings
import media.scryer.weaver.server.Notifications
import media.scryer.weaver.server.ServerModel
import media.scryer.weaver.ui.DeviceCookie

class WeaverApplication : Application() {
    lateinit var model: ServerModel
        private set
    lateinit var settings: AppSettings
        private set

    /** One for the app, so an activity created anew does not start another beside a read that never ends. */
    val inboundReads = InboundReads()

    /** Android TV and Google TV: D-pad first, no browser. */
    var isTv: Boolean = false
        private set

    override fun onCreate() {
        super.onCreate()
        isTv = detectTv(this)
        settings = AppSettings(this, isTv)
        model = ServerModel()
        model.observe { DeviceCookie.follow(it.deviceToken) }
        Notifications.createChannels(this)
    }

    companion object {
        fun of(context: Context): WeaverApplication = context.applicationContext as WeaverApplication

        private fun detectTv(context: Context): Boolean {
            val uiMode = context.getSystemService(UiModeManager::class.java)
            return uiMode?.currentModeType == Configuration.UI_MODE_TYPE_TELEVISION ||
                context.packageManager.hasSystemFeature(PackageManager.FEATURE_LEANBACK)
        }
    }
}
