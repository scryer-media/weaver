// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class OriginsTest {
    private val origin = "http://127.44.9.3:9090"

    @Test fun fixedHostIsLoopback() {
        assertTrue(Origins.isLoopbackV4(Origins.HOST))
        assertEquals("http://127.87.86.1:9090", Origins.origin(Origins.HOST, 9090))
    }

    @Test fun loopbackV4() {
        assertTrue(Origins.isLoopbackV4("127.0.0.1"))
        assertTrue(Origins.isLoopbackV4("127.254.255.254"))
        assertFalse(Origins.isLoopbackV4("127.0.0.01"))
        assertFalse(Origins.isLoopbackV4("127.0.0.256"))
        assertFalse(Origins.isLoopbackV4("128.0.0.1"))
        assertFalse(Origins.isLoopbackV4("127.0.0"))
        assertFalse(Origins.isLoopbackV4("localhost"))
        assertFalse(Origins.isLoopbackV4("127.0.0.1.example.com"))
    }

    @Test fun sameOriginIsExact() {
        assertTrue(Origins.isSameOrigin("$origin/", origin))
        assertTrue(Origins.isSameOrigin("$origin/api/backup?x=1#y", origin))
        assertFalse(Origins.isSameOrigin("https://127.44.9.3:9090/", origin))
        assertFalse(Origins.isSameOrigin("http://127.44.9.3:9091/", origin))
        assertFalse(Origins.isSameOrigin("http://127.44.9.3/", origin))
        assertFalse(Origins.isSameOrigin("http://user@127.44.9.3:9090/", origin))
        assertFalse(Origins.isSameOrigin("http://127.44.9.3:9090@evil.example/", origin))
        assertFalse(Origins.isSameOrigin("http://127.0.0.1:9090/", origin))
        assertFalse(Origins.isSameOrigin(null, origin))
        assertFalse(Origins.isSameOrigin("$origin/", null))
        assertTrue(Origins.isSameOrigin("http://127.1.1.1/", "http://127.1.1.1:80"))
    }

    @Test fun classify() {
        assertEquals(LinkTarget.Local, Origins.classify("$origin/settings", origin))
        assertEquals(LinkTarget.External("https://example.com/a"), Origins.classify("https://example.com/a", origin))
        assertEquals(LinkTarget.External("mailto:a@example.com"), Origins.classify("mailto:a@example.com", origin))
        assertEquals(LinkTarget.Refused, Origins.classify("intent://scan/#Intent;scheme=zxing;end", origin))
        assertEquals(LinkTarget.Refused, Origins.classify("file:///sdcard/x", origin))
        assertEquals(LinkTarget.Refused, Origins.classify("javascript:alert(1)", origin))
        assertEquals(LinkTarget.Refused, Origins.classify("content://media.scryer.weaver.files/x", origin))
        assertEquals(LinkTarget.Refused, Origins.classify("https://user:pw@example.com/", origin))
        assertEquals(LinkTarget.Refused, Origins.classify("https:///nohost", origin))
        assertEquals(LinkTarget.Refused, Origins.classify("not a url", origin))
        assertEquals(LinkTarget.Refused, Origins.classify(null, origin))
    }
}
