// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.server

import android.os.Looper
import media.scryer.weaver.core.DeviceToken
import media.scryer.weaver.core.HostMessage
import media.scryer.weaver.core.OpenItem
import media.scryer.weaver.core.Palette
import media.scryer.weaver.core.PendingOpens

enum class Phase { STOPPED, STARTING, RUNNING, STOPPING, RESTARTING, FAILED }

/** Everything the screens and the notification show about the server, in one value. */
data class ServerState(
    val phase: Phase = Phase.STOPPED,
    /** `http://127.x.y.z:port` once the server owns its socket. */
    val origin: String? = null,
    /** Present while first-run setup is open. Never logged, never put in an intent. */
    val setupCode: String? = null,
    /** Signs the app's own web view in while this run of the server is up. */
    val deviceToken: DeviceToken? = null,
    val activity: HostMessage.Activity? = null,
    /** Why the last run ended, when it ended on its own. */
    val error: String? = null,
    val restartInMs: Long? = null,
    /** Wi-Fi only is on and the device is off Wi-Fi. */
    val offWifi: Boolean = false,
    /** The last lines of log text, already redacted. */
    val recentLog: List<String> = emptyList(),
) {
    val ready: Boolean get() = phase == Phase.RUNNING && origin != null
    val busy: Boolean get() = phase == Phase.STARTING || phase == Phase.STOPPING || phase == Phase.RESTARTING
    val running: Boolean get() = phase != Phase.STOPPED && phase != Phase.FAILED
}

/**
 * The one observable home of app state. Every read and write happens on the
 * main thread; listeners hear each change once, in order.
 */
class ServerModel {
    fun interface Listener {
        fun onChanged(state: ServerState)
    }

    var state = ServerState()
        private set

    /**
     * The palette the web last reported, one per system night mode. A page
     * that follows the system fills each slot with its own mode; a page with
     * a fixed mode fills both alike. Native screens read the slot for the
     * mode the system is in now, so a change of theme while no page is open
     * still shows the right colours.
     */
    private val palettes = HashMap<Boolean, Palette>()

    fun palette(systemNight: Boolean): Palette? = palettes[systemNight]

    private val listeners = LinkedHashSet<Listener>()
    private val paletteListeners = LinkedHashSet<(Palette) -> Unit>()

    /** Files and links handed to the app, waiting for the web to say hello. */
    private val pending = PendingOpens()

    fun update(transform: (ServerState) -> ServerState) {
        checkMain()
        val next = transform(state)
        if (next == state) return
        state = next
        for (listener in listeners.toList()) listener.onChanged(next)
    }

    fun observe(listener: Listener) {
        checkMain()
        listeners += listener
        listener.onChanged(state)
    }

    fun forget(listener: Listener) {
        listeners -= listener
    }

    fun setPalette(systemNight: Boolean, next: Palette) {
        checkMain()
        if (palettes[systemNight] == next) return
        palettes[systemNight] = next
        for (listener in paletteListeners.toList()) listener(next)
    }

    fun observePalette(listener: (Palette) -> Unit) {
        paletteListeners += listener
    }

    fun forgetPalette(listener: (Palette) -> Unit) {
        paletteListeners -= listener
    }

    /** False, and nothing of [items] is kept, when too much is waiting already. */
    fun queueOpen(items: List<OpenItem>): Boolean {
        checkMain()
        return pending.add(items)
    }

    fun takePending(): List<OpenItem> {
        checkMain()
        return pending.takeAll()
    }

    val hasPending: Boolean get() = !pending.isEmpty

    private fun checkMain() {
        check(Looper.myLooper() == Looper.getMainLooper()) { "ServerModel is main-thread only" }
    }
}
