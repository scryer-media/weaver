// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.server

import media.scryer.weaver.core.DeviceToken
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Test

class ServerStartTest {
    private val up = ServerState(phase = Phase.RUNNING, origin = "http://127.87.86.1:9090")

    private fun outcomes(vararg states: ServerState): List<ServerStart.Outcome> {
        val start = ServerStart()
        return states.map(start::on)
    }

    private fun phase(phase: Phase) = ServerState(phase = phase)

    @Test fun aRunningServerIsReadyAtOnce() {
        assertEquals(listOf(ServerStart.Outcome.READY), outcomes(up))
    }

    @Test fun anEarlierEndIsNotThisStart() {
        val waiting = ServerStart.Outcome.WAITING
        val ready = ServerStart.Outcome.READY
        assertEquals(listOf(waiting, waiting, ready), outcomes(phase(Phase.FAILED), phase(Phase.STARTING), up))
        assertEquals(
            listOf(waiting, waiting, waiting, ready),
            outcomes(phase(Phase.STOPPING), phase(Phase.STOPPED), phase(Phase.STARTING), up),
        )
    }

    @Test fun aStartThatEndsHasFailed() {
        val waiting = ServerStart.Outcome.WAITING
        val failed = ServerStart.Outcome.NOT_STARTED
        assertEquals(
            listOf(waiting, waiting, failed),
            outcomes(phase(Phase.STARTING), phase(Phase.RESTARTING), phase(Phase.FAILED)),
        )
        assertEquals(
            listOf(waiting, waiting, failed),
            outcomes(phase(Phase.STARTING), phase(Phase.STOPPING), phase(Phase.STOPPED)),
        )
    }

    @Test fun theStateNeverSpellsTheDeviceToken() {
        val token = "0f".repeat(32)
        assertFalse(up.copy(deviceToken = DeviceToken(token)).toString().contains(token))
    }
}
