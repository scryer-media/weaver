// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import java.net.URLEncoder
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test

class LinkTest {
    private val digest = "ab".repeat(32)
    private val other = "cd".repeat(32)

    private fun request(redirect: String): LinkRequest? =
        LinkRequest.parse("response_type=code&redirect_uri=" + URLEncoder.encode(redirect, "UTF-8") + "&state=x")

    @Test fun onlyScryerWithAnExpectedCertificateIsRecognised() {
        val expected = LinkCaller.expected(" ${digest.uppercase()}, $other ")
        assertEquals(setOf(digest, other), expected)
        assertTrue(LinkCaller.isRecognised("media.scryer.app", listOf(digest), expected))
        assertTrue(LinkCaller.isRecognised("media.scryer.app", listOf(digest, other), expected))
        assertFalse(LinkCaller.isRecognised("media.scryer.app", listOf("ef".repeat(32)), expected))
        assertFalse(LinkCaller.isRecognised("media.scryer.app", listOf(digest, "ef".repeat(32)), expected))
        assertFalse(LinkCaller.isRecognised("media.scryer.app", emptyList(), expected))
        assertFalse(LinkCaller.isRecognised("media.scryer.app.other", listOf(digest), expected))
        assertFalse(LinkCaller.isRecognised(null, listOf(digest), expected))
    }

    @Test fun anEmptyListRecognisesNobody() {
        for (list in listOf("", ",", " ", "abcd", digest.dropLast(1))) {
            val expected = LinkCaller.expected(list)
            assertTrue(list, expected.isEmpty())
            assertFalse(list, LinkCaller.isRecognised("media.scryer.app", listOf(digest), expected))
            assertFalse(list, LinkCaller.isRecognised("media.scryer.app", listOf(""), expected))
        }
    }

    @Test fun eachResultHasItsCode() {
        assertEquals(-1, LinkResult.ServerReady("http://127.87.86.1:9090").code)
        assertEquals(-1, LinkResult.Answered("app:/linked?code=1").code)
        assertEquals(0, LinkResult.Cancelled.code)
        assertEquals(1, LinkResult.CallerNotRecognised.code)
        assertEquals(2, LinkResult.ServerNotStarted.code)
    }

    @Test fun theQueryIsOpenedAsGiven() {
        val query = "client_id=a%20b&redirect_uri=app%3A%2Flinked"
        assertEquals("/oauth/authorize?$query", LinkRequest.parse(query)?.path)
    }

    @Test fun theAnswerIsTheRedirectAddressWithAnyQuery() {
        val web = request("https://app.example.test:8443/linked?from=weaver")!!
        assertTrue(web.isAnswer("https://app.example.test:8443/linked?from=weaver&code=1&state=x"))
        assertTrue(web.isAnswer("HTTPS://APP.example.test:8443/linked?error=access_denied"))
        for (url in listOf(
            "http://app.example.test:8443/linked?code=1",
            "https://app.example.test/linked?code=1",
            "https://app.example.test:8444/linked?code=1",
            "https://app.example.test.evil.test:8443/linked?code=1",
            "https://app.example.test:8443@evil.test/linked?code=1",
            "https://user@app.example.test:8443/linked?code=1",
            "https://app.example.test:8443/linked/more?code=1",
            "https://app.example.test:8443/linke?code=1",
            "https://app.example.test:8443/other/../linked?code=1",
            "https://app.example.test:8443/Linked?code=1",
            "https://app.example.test:8443\\@evil.test/linked",
            "not a url",
            "",
        )) assertFalse(url, web.isAnswer(url))
    }

    @Test fun defaultPortsAndAnEmptyPathAreTheSameAddress() {
        val bare = request("https://app.example.test")!!
        assertTrue(bare.isAnswer("https://app.example.test/?code=1"))
        assertTrue(bare.isAnswer("https://app.example.test:443/?code=1"))
        assertFalse(bare.isAnswer("https://app.example.test:80/?code=1"))
    }

    @Test fun anAppSchemeIsMatchedWhole() {
        val scheme = request("media.scryer.app:/linked")!!
        assertTrue(scheme.isAnswer("media.scryer.app:/linked?code=1"))
        assertFalse(scheme.isAnswer("media.scryer.app://linked?code=1"))
        assertFalse(scheme.isAnswer("media.scryer.app:/linked/x?code=1"))
        assertFalse(scheme.isAnswer("media.scryer.application:/linked?code=1"))
        val host = request("media.scryer.app://linked")!!
        assertTrue(host.isAnswer("media.scryer.app://linked?code=1"))
        assertFalse(host.isAnswer("media.scryer.app://other?code=1"))
    }

    @Test fun aRequestWithoutOneUsableRedirectIsMalformed() {
        assertNull(LinkRequest.parse(""))
        assertNull(LinkRequest.parse("client_id=a"))
        assertNull(LinkRequest.parse("redirect_uri="))
        assertNull(LinkRequest.parse("redirect_uri=%zz"))
        assertNull(LinkRequest.parse("redirect_uri=linked"))
        assertNull(LinkRequest.parse("redirect_uri=app%3Alinked"))
        assertNull(LinkRequest.parse("redirect_uri=https%3A%2F%2Fa%40b.test%2F"))
        assertNull(LinkRequest.parse("redirect_uri=app%3A%2Fa&redirect_uri=app%3A%2Fb"))
        assertNull(LinkRequest.parse("redirect_uri=app%3A%2Fa#x"))
        assertNull(LinkRequest.parse("redirect_uri=app%3A%2Fa\n"))
    }

    @Test fun theQueryIsBoundedInBytes() {
        val start = "redirect_uri=app%3A%2Fa&state="
        val room = LinkContract.MAX_QUERY_BYTES - start.length
        assertNotNull(LinkRequest.parse(start + "s".repeat(room)))
        assertNull(LinkRequest.parse(start + "s".repeat(room + 1)))
        assertNull(LinkRequest.parse(start + "\u00e9".repeat(room / 2 + 1)))
    }
}
