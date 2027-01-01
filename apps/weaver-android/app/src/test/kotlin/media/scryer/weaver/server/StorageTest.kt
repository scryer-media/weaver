// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.server

import java.io.File
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Test

class StorageTest {
    private fun volume(name: String, free: Long) = StorageOption(File("/storage/$name"), name, removable = false, freeBytes = free, totalBytes = 1000)

    private val internal = volume("internal", 11)
    private val usb = volume("usb", 412)
    private val card = volume("card", 58)
    private val all = listOf(internal, usb, card)

    @Test fun theRoomiestVolumeUntilOneIsPicked() {
        assertEquals(usb, Storage.roomiest(all, null))
        assertEquals(internal, Storage.roomiest(all, "/storage/internal"))
        assertEquals(usb, Storage.roomiest(all, "/storage/gone"))
        assertNull(Storage.roomiest(emptyList(), null))
    }
}
