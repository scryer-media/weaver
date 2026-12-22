// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.server

import android.content.Context
import android.os.Environment
import android.os.StatFs
import android.os.storage.StorageManager
import java.io.File
import java.io.IOException

/** One volume's media folder for this app: internal storage, an SD card or a USB drive. */
data class StorageOption(
    val root: File,
    val label: String,
    val removable: Boolean,
    val freeBytes: Long,
    val totalBytes: Long,
)

object Storage {
    /** Every mounted volume's media folder. Reads the disk: never call on the main thread. */
    fun options(context: Context): List<StorageOption> {
        val manager = context.getSystemService(StorageManager::class.java)
        // The media folders, unlike the app's data folders, are ones a media
        // player or file manager on the device can still read on Android 11+.
        @Suppress("DEPRECATION")
        val mediaDirs = context.externalMediaDirs
        return mediaDirs.filterNotNull().mapNotNull { dir ->
            if (Environment.getExternalStorageState(dir) != Environment.MEDIA_MOUNTED) return@mapNotNull null
            if (!dir.isDirectory && !dir.mkdirs()) return@mapNotNull null
            val volume = manager.getStorageVolume(dir)
            StorageOption(
                root = dir,
                label = volume?.getDescription(context) ?: dir.path,
                removable = volume?.isRemovable == true,
                freeBytes = freeBytes(manager, dir),
                totalBytes = dir.totalSpace,
            )
        }
    }

    /** Room Weaver may use there, counting cached data Android would clear for it. */
    private fun freeBytes(manager: StorageManager, dir: File): Long =
        try {
            manager.getAllocatableBytes(manager.getUuidForPath(dir))
        } catch (_: IOException) {
            StatFs(dir.path).availableBytes
        }

    /** The picked folder if it is still mounted, else the first one, else app storage. */
    fun resolve(context: Context, picked: String?): File {
        val options = options(context)
        return options.firstOrNull { it.root.path == picked }?.root
            ?: options.firstOrNull()?.root
            ?: appMedia(context)
    }

    /** The picked volume, else the one with the most room: what a TV's first screen starts with. */
    fun roomiest(options: List<StorageOption>, picked: String?): StorageOption? =
        options.firstOrNull { it.root.path == picked } ?: options.maxByOrNull { it.freeBytes }

    /** Where downloads go when no volume is mounted. */
    fun appMedia(context: Context) = File(context.filesDir, "media")
}
