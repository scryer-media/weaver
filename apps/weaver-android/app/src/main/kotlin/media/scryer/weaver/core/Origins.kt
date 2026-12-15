// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import java.net.URI
import java.net.URISyntaxException

/** Where a URL points, from the point of view of the in-app web screen. */
sealed interface LinkTarget {
    /** A page or resource of the local server. */
    data object Local : LinkTarget

    /** Something a browser or mail app should open. */
    data class External(val uri: String) : LinkTarget

    /** Anything else; never opened. */
    data object Refused : LinkTarget
}

object Origins {
    /**
     * The one loopback address the server binds on Android. The network
     * security config permits cleartext to this address and no other.
     */
    const val HOST = "127.87.86.1"

    fun origin(host: String, port: Int): String = "http://$host:$port"

    /** A dotted IPv4 literal inside 127.0.0.0/8. */
    fun isLoopbackV4(host: String): Boolean {
        val parts = host.split('.')
        if (parts.size != 4) return false
        for (part in parts) {
            if (part.isEmpty() || part.length > 3 || !part.all { it in '0'..'9' }) return false
            if (part.length > 1 && part[0] == '0') return false
            if (part.toInt() > 255) return false
        }
        return parts[0] == "127"
    }

    /** True only for an http URL on exactly this origin, with no user info. */
    fun isSameOrigin(url: String?, origin: String?): Boolean {
        if (url == null || origin == null) return false
        val uri = parse(url) ?: return false
        val expected = parse(origin) ?: return false
        return uri.scheme.equals("http", ignoreCase = true) &&
            uri.rawUserInfo == null &&
            uri.host != null && uri.host == expected.host &&
            effectivePort(uri) == effectivePort(expected)
    }

    fun classify(url: String?, origin: String?): LinkTarget {
        if (url == null) return LinkTarget.Refused
        if (isSameOrigin(url, origin)) return LinkTarget.Local
        val uri = parse(url) ?: return LinkTarget.Refused
        return when (uri.scheme?.lowercase()) {
            "https", "http" ->
                if (uri.host.isNullOrEmpty() || uri.rawUserInfo != null) LinkTarget.Refused
                else LinkTarget.External(url)
            "mailto" -> LinkTarget.External(url)
            else -> LinkTarget.Refused
        }
    }

    private fun effectivePort(uri: URI): Int = if (uri.port == -1) 80 else uri.port

    private fun parse(url: String): URI? = try {
        URI(url)
    } catch (_: URISyntaxException) {
        null
    }
}
