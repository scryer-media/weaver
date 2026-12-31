// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import org.junit.Assert.assertEquals
import org.junit.Test

class KeyboardInsetTest {
    @Test
    fun aKeyboardThatFloatsOnATvIsLeftTheBottomOfTheScreen() {
        assertEquals(486, KeyboardInset.bottom(tv = true, visible = true, reported = 0, height = 1080))
    }

    @Test
    fun aKeyboardThatSaysItsHeightGetsThat() {
        assertEquals(480, KeyboardInset.bottom(tv = true, visible = true, reported = 480, height = 1080))
        assertEquals(700, KeyboardInset.bottom(tv = false, visible = true, reported = 700, height = 2400))
    }

    @Test
    fun noKeyboardAndAPhonesFloatingOneTakeNothing() {
        assertEquals(0, KeyboardInset.bottom(tv = true, visible = false, reported = 0, height = 1080))
        assertEquals(0, KeyboardInset.bottom(tv = false, visible = true, reported = 0, height = 2400))
    }
}
