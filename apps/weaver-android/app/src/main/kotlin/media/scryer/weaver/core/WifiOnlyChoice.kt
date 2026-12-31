// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

/** What carries the network in use, the transports under a VPN included. */
data class NetworkCarriers(val ethernet: Boolean, val wifi: Boolean, val cellular: Boolean)

/** Whether "Wi-Fi only" is a choice to offer: on a cable alone it changes nothing. */
object WifiOnlyChoice {
    fun offered(inUse: NetworkCarriers?): Boolean =
        inUse == null || !inUse.ethernet || inUse.wifi || inUse.cellular
}
