// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Test

class NetworkSnapshotTest {
    @Test fun mergesLinksByNameAndTakesDefaultGateways() {
        val wifi = NetLink(
            "wlan0",
            listOf(RawAddress("192.168.1.20", 24, 0), RawAddress("fe80::aa%wlan0", 64, NetworkSnapshot.IFA_F_TENTATIVE)),
            listOf(
                NetRoute("192.168.1.0", 24, null, "wlan0"),
                NetRoute("0.0.0.0", 0, "192.168.1.1", "wlan0"),
                NetRoute("::", 0, "fe80::1%wlan0", "wlan0"),
            ),
        )
        val wifiAgain = NetLink("wlan0", listOf(RawAddress("192.168.1.20", 24, 0), RawAddress("2001:DB8::9", 64, NetworkSnapshot.IFA_F_DEPRECATED)), emptyList())
        val cell = NetLink("rmnet_data0", listOf(RawAddress("10.0.0.2", 30, 0)), listOf(NetRoute("0.0.0.0", 0, "0.0.0.0", "rmnet_data0")))
        val out = NetworkSnapshot.build(listOf(wifi, cell, wifiAgain))
        assertEquals(listOf("rmnet_data0", "wlan0"), out.map { it.name })
        val cellOut = out[0]
        assertNull("an unspecified gateway is no gateway", cellOut.gatewayV4)
        val wlan = out[1]
        assertEquals("192.168.1.1", wlan.gatewayV4)
        assertEquals("fe80::1", wlan.gatewayV6)
        assertEquals(
            listOf(
                NetAddress("192.168.1.20", 24, deprecated = false, tentative = false),
                NetAddress("fe80::aa", 64, deprecated = false, tentative = true),
                NetAddress("2001:db8::9", 64, deprecated = true, tentative = false),
            ),
            wlan.addresses,
        )
    }

    @Test fun refusesBadNamesAndAddresses() {
        val out = NetworkSnapshot.build(
            listOf(
                NetLink("bad name;rm", listOf(RawAddress("10.0.0.1", 8, 0)), emptyList()),
                NetLink(null, listOf(RawAddress("10.0.0.1", 8, 0)), emptyList()),
                NetLink("eth0", listOf(RawAddress("not-an-ip", 8, 0), RawAddress("10.0.0.300", 8, 0), RawAddress("10.0.0.1", 99, 0)), emptyList()),
            ),
        )
        assertEquals(listOf("eth0"), out.map { it.name })
        assertEquals(emptyList<NetAddress>(), out.single().addresses)
    }

    @Test fun boundsTheSnapshot() {
        val links = (0 until 100).map { i -> NetLink("if$i", (0 until 100).map { RawAddress("10.$i.0.${it + 1}", 24, 0) }, emptyList()) }
        val out = NetworkSnapshot.build(links)
        assertEquals(64, out.size)
        assertEquals(64, out.first().addresses.size)
    }

    @Test fun stripScope() {
        assertEquals("fe80::1", NetworkSnapshot.stripScope("fe80::1%wlan0"))
        assertEquals("10.1.2.3", NetworkSnapshot.stripScope("/10.1.2.3"))
        assertNull(NetworkSnapshot.stripScope("10.1.2"))
        assertNull(NetworkSnapshot.stripScope("example.com"))
        assertNull(NetworkSnapshot.stripScope(""))
    }
}
