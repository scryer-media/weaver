// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import java.util.concurrent.CountDownLatch
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class InboundReadsTest {
    @Test fun aReadThatNeverEndsHoldsABoundedNumberBehindIt() {
        val reads = InboundReads(maxWaiting = 2)
        val started = CountDownLatch(1)
        val answer = CountDownLatch(1)
        val rest = CountDownLatch(2)
        assertTrue(
            reads.submit {
                started.countDown()
                answer.await()
            },
        )
        // Read on a thread of its own: the caller is not held by it.
        started.await()
        assertTrue(reads.submit { rest.countDown() })
        assertTrue(reads.submit { rest.countDown() })
        assertFalse(reads.submit { error("not run") })
        answer.countDown()
        rest.await()
    }
}
