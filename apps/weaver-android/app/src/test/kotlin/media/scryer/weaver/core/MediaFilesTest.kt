// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import java.io.File
import java.nio.file.Files
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder

class MediaFilesTest {
    @get:Rule val folder = TemporaryFolder()

    private fun file(path: String) = File(folder.root, path).apply {
        parentFile!!.mkdirs()
        writeText("x")
    }

    @Test fun onlyAFileInsideARootIsOpened() {
        val root = File(folder.root, "media").apply { mkdirs() }
        val film = file("media/complete/film/a.mkv")
        val database = file("weaver.db")
        val neighbour = file("media-other/a.mkv")
        val roots = listOf(File(folder.root, "unmounted"), root)

        assertEquals(film.canonicalFile, MediaFiles.inside(film.path, roots))
        assertNull(MediaFiles.inside(database.path, roots))
        assertNull(MediaFiles.inside(neighbour.path, roots))
        assertNull(MediaFiles.inside("${root.path}/../weaver.db", roots))
        assertNull(MediaFiles.inside(film.parent!!, roots))
        assertNull(MediaFiles.inside("${root.path}/complete/gone.mkv", roots))
        assertNull(MediaFiles.inside(film.path, emptyList()))
    }

    @Test fun aLinkOutOfTheRootIsNotFollowed() {
        val root = File(folder.root, "media").apply { mkdirs() }
        val database = file("weaver.db")
        val link = File(root, "film.mkv")
        Files.createSymbolicLink(link.toPath(), database.toPath())
        assertNull(MediaFiles.inside(link.path, listOf(root)))
    }
}
