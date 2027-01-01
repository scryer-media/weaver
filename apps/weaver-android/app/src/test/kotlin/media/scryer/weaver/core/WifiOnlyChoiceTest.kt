// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class WifiOnlyChoiceTest {
    private fun offered(ethernet: Boolean = false, wifi: Boolean = false, cellular: Boolean = false) =
        WifiOnlyChoice.offered(NetworkCarriers(ethernet, wifi, cellular))

    @Test fun aCableAloneOffersNoChoice() {
        assertFalse(offered(ethernet = true))
    }

    @Test fun wifiAndMobileDataOfferIt() {
        assertTrue(offered(wifi = true))
        assertTrue(offered(cellular = true))
        // A VPN names every network it may use.
        assertTrue(offered(ethernet = true, wifi = true))
        assertTrue(offered(ethernet = true, cellular = true))
    }

    @Test fun noNetworkYetOffersIt() {
        assertTrue(WifiOnlyChoice.offered(null))
    }
}
