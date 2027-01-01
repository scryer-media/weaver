// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.ui

import android.webkit.CookieManager
import media.scryer.weaver.core.DeviceToken
import media.scryer.weaver.core.Origins

/**
 * The cookie that makes this app's web views the owner of the server it runs.
 * It follows the server: replaced when a start sends a new token, removed when
 * the server is down. Main thread only.
 */
object DeviceCookie {
    private const val NAME = "weaver_device"

    // Cookies are kept by host, whatever the port.
    private const val URL = "http://${Origins.HOST}/"
    private const val ATTRIBUTES = "Path=/; HttpOnly; SameSite=Strict"

    private var token: DeviceToken? = null

    /** Set once a web view exists: a server started at boot loads no web component for a cookie. */
    private var used = false

    /** Hears every change of the server's token. */
    fun follow(next: DeviceToken?) {
        if (next == token) return
        token = next
        if (used) write {}
    }

    /** Puts the cookie in place, then runs `then` on the main thread. */
    fun prepare(then: () -> Unit) {
        used = true
        write(then)
    }

    private fun write(then: () -> Unit) {
        val value = token?.let { "$NAME=${it.value}; $ATTRIBUTES" } ?: "$NAME=; $ATTRIBUTES; Max-Age=0"
        CookieManager.getInstance().setCookie(URL, value) { then() }
    }
}
