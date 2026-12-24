// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

/** One of Android's networks: whether it is the one in use, and whether it is a local one. */
data class LanLink(val inUse: Boolean, val local: Boolean, val addresses: List<RawAddress>)

/** Picks the IPv4 address other devices at home reach this one at. */
object LanAddress {
    /** The address on the local network in use, else on any other; null when there is none. */
    fun pick(links: Collection<LanLink>): String? = links
        .filter { it.local }
        .sortedByDescending { it.inUse }
        .firstNotNullOfOrNull { link -> link.addresses.firstNotNullOfOrNull(::reachable) }

    private fun reachable(address: RawAddress): String? {
        if (address.flags and (NetworkSnapshot.IFA_F_DEPRECATED or NetworkSnapshot.IFA_F_TENTATIVE) != 0) return null
        val ip = NetworkSnapshot.stripScope(address.ip)?.takeIf { !it.contains(':') } ?: return null
        // This host, this device itself, and one no network has given an address.
        if (ip.startsWith("0.") || ip.startsWith("127.") || ip.startsWith("169.254.")) return null
        return ip
    }
}
