// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class WebComponentTest {
    @Test fun onlyAnOlderVersionIsOutdated() {
        assertTrue(WebComponent.isOutdated("91.0.4472.114"))
        assertTrue(WebComponent.isOutdated("110.0.5481.153"))
        assertFalse(WebComponent.isOutdated("111.0.5563.116"))
        assertFalse(WebComponent.isOutdated("151.0.1.2"))
        assertFalse(WebComponent.isOutdated("custom build"))
        assertFalse(WebComponent.isOutdated(null))
    }
}
