// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Test

class FilePickersTest {
    @Test fun theTvPlaceholderAndThePhotoPickerAreNotFilePickers() {
        assertNull(FilePickers.choose(emptyList()))
        assertNull(FilePickers.choose(listOf("com.google.android.photopicker", "com.android.tv.frameworkpackagestubs")))
        assertNull(FilePickers.choose(listOf("com.google.android.providers.media.module")))
    }

    @Test fun aRealPickerIsFoundBehindThem() {
        val packages = listOf("com.google.android.photopicker", "com.android.tv.frameworkpackagestubs", "org.example.files")
        assertEquals("org.example.files", FilePickers.choose(packages))
        assertEquals("com.android.documentsui", FilePickers.choose(listOf("com.android.documentsui")))
    }
}
