// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

data class NetAddress(val ip: String, val prefix: Int, val deprecated: Boolean, val tentative: Boolean)

data class NetInterface(
    val name: String,
    val gatewayV4: String?,
    val gatewayV6: String?,
    val addresses: List<NetAddress>,
)

/** A route as Android reports it: destination prefix, optional gateway, optional interface. */
data class NetRoute(val destination: String, val prefixLength: Int, val gateway: String?, val iface: String?)

/** One Android network's link: its interface, its addresses with their kernel flags, its routes. */
data class NetLink(val iface: String?, val addresses: List<RawAddress>, val routes: List<NetRoute>)

data class RawAddress(val ip: String, val prefix: Int, val flags: Int)

/**
 * Turns Android's per-network link properties into the snapshot the server
 * reads: one entry per interface, its default gateways, its addresses.
 */
object NetworkSnapshot {
    /** Linux `IFA_F_DEPRECATED` and `IFA_F_TENTATIVE`, as `LinkAddress.getFlags()` reports them. */
    const val IFA_F_DEPRECATED = 0x20
    const val IFA_F_TENTATIVE = 0x40

    private const val MAX_INTERFACES = 64
    private const val MAX_ADDRESSES = 64
    private val NAME = Regex("[A-Za-z0-9_.@:-]{1,15}")

    fun build(links: Collection<NetLink>): List<NetInterface> {
        val byName = sortedMapOf<String, Builder>()
        for (link in links) {
            val name = link.iface?.takeIf(NAME::matches) ?: continue
            val entry = byName.getOrPut(name) { Builder(name) }
            for (address in link.addresses) {
                val ip = stripScope(address.ip) ?: continue
                val max = if (ip.contains(':')) 128 else 32
                if (address.prefix !in 0..max) continue
                entry.addresses.putIfAbsent(
                    ip,
                    NetAddress(
                        ip,
                        address.prefix,
                        deprecated = address.flags and IFA_F_DEPRECATED != 0,
                        tentative = address.flags and IFA_F_TENTATIVE != 0,
                    ),
                )
            }
            for (route in link.routes) {
                if (route.prefixLength != 0) continue
                val gateway = route.gateway?.let(::stripScope) ?: continue
                if (isUnspecified(gateway)) continue
                val owner = route.iface?.takeIf(NAME::matches) ?: name
                val target = byName.getOrPut(owner) { Builder(owner) }
                if (gateway.contains(':')) {
                    if (target.gatewayV6 == null) target.gatewayV6 = gateway
                } else if (target.gatewayV4 == null) {
                    target.gatewayV4 = gateway
                }
            }
        }
        return byName.values.take(MAX_INTERFACES).map { it.build() }
    }

    /** `fe80::1%wlan0` to `fe80::1`; null for anything that is not an address literal. */
    fun stripScope(ip: String): String? {
        val bare = ip.substringBefore('%').removePrefix("/")
        if (bare.isEmpty() || bare.length > 45) return null
        val v6 = bare.contains(':')
        val ok = if (v6) bare.all { it.isDigit() || it in 'a'..'f' || it in 'A'..'F' || it == ':' || it == '.' }
        else bare.split('.').let { parts -> parts.size == 4 && parts.all { p -> p.toIntOrNull() in 0..255 && p.isNotEmpty() && p.length <= 3 } }
        return if (ok) bare.lowercase() else null
    }

    private fun isUnspecified(ip: String): Boolean =
        ip == "0.0.0.0" || ip.all { it == ':' || it == '0' }

    private class Builder(val name: String) {
        var gatewayV4: String? = null
        var gatewayV6: String? = null
        val addresses = LinkedHashMap<String, NetAddress>()

        fun build() = NetInterface(name, gatewayV4, gatewayV6, addresses.values.take(MAX_ADDRESSES))
    }
}
