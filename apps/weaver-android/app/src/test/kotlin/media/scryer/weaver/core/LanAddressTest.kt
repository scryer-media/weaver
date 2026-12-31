// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Test

class LanAddressTest {
    private fun link(vararg ips: String, inUse: Boolean = false, local: Boolean = true, flags: Int = 0) =
        LanLink(inUse, local, ips.map { RawAddress(it, if (it.contains(':')) 64 else 24, flags) })

    @Test fun theIpv4AddressOfTheLocalNetwork() {
        assertEquals("192.168.1.42", LanAddress.pick(listOf(link("fe80::1%wlan0", "2001:db8::2", "192.168.1.42"))))
    }

    @Test fun theNetworkInUseComesFirst() {
        assertEquals("10.0.0.5", LanAddress.pick(listOf(link("192.168.1.42"), link("10.0.0.5", inUse = true))))
        // A VPN or mobile data is in use: the address at home is still the local network's.
        assertEquals("192.168.1.42", LanAddress.pick(listOf(link("10.8.0.2", inUse = true, local = false), link("192.168.1.42"))))
    }

    @Test fun noLocalNetworkIsNoAddress() {
        assertNull(LanAddress.pick(emptyList()))
        assertNull(LanAddress.pick(listOf(link("10.64.0.9", inUse = true, local = false))))
        assertNull(LanAddress.pick(listOf(link("fe80::1", "2001:db8::2"))))
        assertNull(LanAddress.pick(listOf(link("169.254.10.1", "127.0.0.1", "0.0.0.0", "not an address"))))
        assertNull(LanAddress.pick(listOf(link("192.168.1.42", flags = NetworkSnapshot.IFA_F_DEPRECATED))))
        assertNull(LanAddress.pick(listOf(link("192.168.1.42", flags = NetworkSnapshot.IFA_F_TENTATIVE))))
    }
}
