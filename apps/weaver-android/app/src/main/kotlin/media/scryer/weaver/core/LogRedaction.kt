// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

/**
 * Keeps secrets out of log text the app shows or shares.
 *
 * Any line that names the setup code, the device token, a cookie or a session is dropped whole,
 * and every known secret value is masked wherever it appears.
 */
object LogRedaction {
    private val SENSITIVE = listOf("setup_code", "setup code", "cookie", "session", "password", "api_key", "token", "weaver_device")

    fun redact(line: String, secrets: Collection<String>): String? {
        val lower = line.lowercase()
        if (SENSITIVE.any { lower.contains(it) }) return null
        if (line.startsWith(HostChannel.PREFIX)) return null
        var out = line
        for (secret in secrets) {
            if (secret.length >= 4) out = out.replace(secret, "****")
        }
        return out
    }
}
