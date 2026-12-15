// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.server

import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import media.scryer.weaver.WeaverApplication

/** Brings the server back after a reboot or an app update, if it was running and the person asked for that. */
class BootReceiver : BroadcastReceiver() {
    override fun onReceive(context: Context, intent: Intent) {
        if (intent.action != Intent.ACTION_BOOT_COMPLETED && intent.action != Intent.ACTION_MY_PACKAGE_REPLACED) return
        val settings = WeaverApplication.of(context).settings
        if (settings.startOnBoot && settings.wantsRunning) WeaverService.start(context)
    }
}
