// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.server

import android.content.Context
import android.net.ConnectivityManager
import android.net.LinkProperties
import android.net.Network
import android.net.NetworkCapabilities
import android.net.NetworkRequest
import android.os.Handler
import media.scryer.weaver.core.NetInterface
import media.scryer.weaver.core.NetLink
import media.scryer.weaver.core.NetRoute
import media.scryer.weaver.core.NetworkSnapshot
import media.scryer.weaver.core.RawAddress

/**
 * Follows every network Android gives this app, VPNs included, and reports
 * the whole interface snapshot each time any of them changes. Apart from
 * that it knows whether the network in use is Wi-Fi or Ethernet.
 */
class NetworkWatcher(
    context: Context,
    private val handler: Handler,
    private val onSnapshot: (List<NetInterface>) -> Unit,
    private val onWifiChanged: () -> Unit,
) {
    private val connectivity = context.getSystemService(ConnectivityManager::class.java)
    private val links = HashMap<Network, LinkProperties>()
    private var registered = false

    var current: List<NetInterface> = emptyList()
        private set

    private val callback = object : ConnectivityManager.NetworkCallback() {
        override fun onLinkPropertiesChanged(network: Network, linkProperties: LinkProperties) {
            links[network] = linkProperties
            publish()
        }

        override fun onLost(network: Network) {
            if (links.remove(network) != null) publish()
        }
    }

    /** The network in use is Wi-Fi or Ethernet; false until Android has named one. */
    var onWifi: Boolean = false
        private set

    private val default = object : ConnectivityManager.NetworkCallback() {
        override fun onCapabilitiesChanged(network: Network, capabilities: NetworkCapabilities) =
            setOnWifi(isWifi(capabilities))

        override fun onLost(network: Network) = setOnWifi(false)
    }

    private fun setOnWifi(now: Boolean) {
        if (now == onWifi) return
        onWifi = now
        onWifiChanged()
    }

    /** A VPN carries the transports under it, so one that may use mobile data does not count. */
    private fun isWifi(capabilities: NetworkCapabilities): Boolean =
        (capabilities.hasTransport(NetworkCapabilities.TRANSPORT_WIFI) ||
            capabilities.hasTransport(NetworkCapabilities.TRANSPORT_ETHERNET)) &&
            !capabilities.hasTransport(NetworkCapabilities.TRANSPORT_CELLULAR)

    fun start() {
        if (registered) return
        val request = NetworkRequest.Builder()
            .removeCapability(NetworkCapabilities.NET_CAPABILITY_NOT_VPN)
            .build()
        connectivity.registerNetworkCallback(request, callback, handler)
        connectivity.registerDefaultNetworkCallback(default, handler)
        registered = true
    }

    fun stop() {
        if (!registered) return
        connectivity.unregisterNetworkCallback(callback)
        connectivity.unregisterNetworkCallback(default)
        onWifi = false
        registered = false
        links.clear()
    }

    private fun publish() {
        val next = NetworkSnapshot.build(links.values.map(::toLink))
        if (next == current) return
        current = next
        onSnapshot(next)
    }

    private fun toLink(properties: LinkProperties): NetLink = NetLink(
        iface = properties.interfaceName,
        addresses = properties.linkAddresses.mapNotNull { link ->
            link.address.hostAddress?.let { RawAddress(it, link.prefixLength, link.flags) }
        },
        routes = properties.routes.map { route ->
            NetRoute(
                destination = route.destination.address.hostAddress.orEmpty(),
                prefixLength = route.destination.prefixLength,
                gateway = if (route.hasGateway()) route.gateway?.hostAddress else null,
                iface = route.`interface`,
            )
        },
    )
}
