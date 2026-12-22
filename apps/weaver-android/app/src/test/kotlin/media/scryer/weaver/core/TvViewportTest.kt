// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import org.junit.Assert.assertEquals
import org.junit.Test

class TvViewportTest {
    @Test
    fun everyPanelIsLaidOutAtTheSameWidth() {
        assertEquals(160, TvViewport.densityDpi(1280))
        assertEquals(240, TvViewport.densityDpi(1920))
        assertEquals(480, TvViewport.densityDpi(3840))
    }

    @Test
    fun aWidthThatDoesNotDivideIsRounded() {
        assertEquals(171, TvViewport.densityDpi(1366))
    }
}
