// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.server

import android.content.Context
import android.net.ConnectivityManager
import android.net.NetworkCapabilities
import media.scryer.weaver.core.LanAddress
import media.scryer.weaver.core.LanLink
import media.scryer.weaver.core.RawAddress

/** This device's address on the local network, as Android's own link properties give it. */
object LanAddresses {
    fun current(context: Context): String? {
        val connectivity = context.getSystemService(ConnectivityManager::class.java)
        val inUse = connectivity.activeNetwork
        // The networks as they are now, asked for once: there is nothing to follow.
        @Suppress("DEPRECATION")
        val networks = connectivity.allNetworks
        return LanAddress.pick(
            networks.mapNotNull { network ->
                val capabilities = connectivity.getNetworkCapabilities(network) ?: return@mapNotNull null
                val link = connectivity.getLinkProperties(network) ?: return@mapNotNull null
                LanLink(
                    inUse = network == inUse,
                    local = isLocal(capabilities),
                    addresses = link.linkAddresses.mapNotNull { address ->
                        address.address.hostAddress?.let { RawAddress(it, address.prefixLength, address.flags) }
                    },
                )
            },
        )
    }

    /** Wi-Fi or Ethernet. A VPN over either has an address no device at home can reach. */
    private fun isLocal(capabilities: NetworkCapabilities): Boolean =
        (capabilities.hasTransport(NetworkCapabilities.TRANSPORT_WIFI) ||
            capabilities.hasTransport(NetworkCapabilities.TRANSPORT_ETHERNET)) &&
            !capabilities.hasTransport(NetworkCapabilities.TRANSPORT_VPN)
}
