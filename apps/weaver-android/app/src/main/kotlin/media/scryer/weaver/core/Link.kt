// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import android.app.Activity
import java.net.URI
import java.net.URISyntaxException
import java.net.URLDecoder

/** The names another app uses to link itself through [media.scryer.weaver.ui.LinkActivity]. */
object LinkContract {
    const val ACTION = "media.scryer.weaver.action.LINK"
    const val EXTRA_AUTHORIZE_QUERY = "media.scryer.weaver.extra.AUTHORIZE_QUERY"
    const val EXTRA_ORIGIN = "media.scryer.weaver.extra.ORIGIN"
    const val EXTRA_REDIRECT_URL = "media.scryer.weaver.extra.REDIRECT_URL"

    /** The one app that may ask. */
    const val CALLER_PACKAGE = "media.scryer.app"

    const val MAX_QUERY_BYTES = 4096
}

/** How a link request ends. */
sealed interface LinkResult {
    /** The server is up, at this origin. */
    data class ServerReady(val origin: String) : LinkResult

    /** The person answered; the address the answer goes to. */
    class Answered(val redirectUrl: String) : LinkResult

    /** The person left, or the request was malformed. */
    data object Cancelled : LinkResult

    data object CallerNotRecognised : LinkResult

    data object ServerNotStarted : LinkResult

    val code: Int
        get() = when (this) {
            is ServerReady, is Answered -> Activity.RESULT_OK
            Cancelled -> Activity.RESULT_CANCELED
            CallerNotRecognised -> Activity.RESULT_FIRST_USER
            ServerNotStarted -> Activity.RESULT_FIRST_USER + 1
        }
}

/** Which app may link. */
object LinkCaller {
    private val DIGEST = Regex("[0-9a-f]{64}")

    /** The digests a build expects: SHA-256 in hex, comma-separated. */
    fun expected(list: String): Set<String> =
        list.split(',').map { it.trim().lowercase() }.filterTo(LinkedHashSet()) { DIGEST.matches(it) }

    /**
     * True only for Scryer signed with an expected certificate. `signers` are
     * the SHA-256 digests of everyone who signed it, and each must be expected.
     */
    fun isRecognised(packageName: String?, signers: Collection<String>, expected: Set<String>): Boolean =
        packageName == LinkContract.CALLER_PACKAGE &&
            signers.isNotEmpty() &&
            signers.all { it.lowercase() in expected }
}

/** One authorize request: the page to open and the address its answer goes to. */
class LinkRequest private constructor(private val query: String, private val redirect: RedirectTarget) {
    val path: String get() = "/oauth/authorize?$query"

    /** Whether `url` is the answer: the redirect address, with whatever query it was given. */
    fun isAnswer(url: String): Boolean = RedirectTarget.of(url) == redirect

    /** Where a redirect goes, without its query. */
    private data class RedirectTarget(val scheme: String, val host: String?, val port: Int, val path: String) {
        companion object {
            fun of(url: String): RedirectTarget? {
                val uri = try {
                    URI(url)
                } catch (_: URISyntaxException) {
                    return null
                }
                val scheme = uri.scheme?.lowercase() ?: return null
                if (uri.isOpaque) return null
                // An authority that does not read as host and port may hide user info.
                if (uri.rawAuthority != null && (uri.host == null || uri.rawUserInfo != null)) return null
                val port = when {
                    uri.port != -1 -> uri.port
                    scheme == "http" -> 80
                    scheme == "https" -> 443
                    else -> -1
                }
                // A web view writes an http address with no path as "/".
                val path = uri.rawPath.orEmpty().ifEmpty { if (scheme == "http" || scheme == "https") "/" else "" }
                return RedirectTarget(scheme, uri.host?.lowercase(), port, path)
            }
        }
    }

    companion object {
        private const val REDIRECT_FIELD = "redirect_uri"

        /** Null for a query that is empty, too long, or names no single usable redirect address. */
        fun parse(query: String): LinkRequest? {
            if (query.isEmpty() || query.toByteArray(Charsets.UTF_8).size > LinkContract.MAX_QUERY_BYTES) return null
            if (query.any { it == '#' || it <= ' ' }) return null
            val values = query.split('&').mapNotNull { field ->
                if (decode(field.substringBefore('=')) != REDIRECT_FIELD) return@mapNotNull null
                decode(field.substringAfter('=', "")) ?: return null
            }
            val redirect = values.singleOrNull()?.let { RedirectTarget.of(it) } ?: return null
            return LinkRequest(query, redirect)
        }

        private fun decode(text: String): String? = try {
            URLDecoder.decode(text, Charsets.UTF_8.name())
        } catch (_: IllegalArgumentException) {
            null
        }
    }
}
