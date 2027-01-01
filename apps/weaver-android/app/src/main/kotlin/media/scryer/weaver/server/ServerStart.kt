// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.server

/**
 * Follows the server from a start request to its answer. The state before the
 * request may already be stopped or failed, or be a stop still finishing, so
 * an end counts only once the server was seen on its way up.
 */
class ServerStart {
    enum class Outcome { WAITING, READY, NOT_STARTED }

    private var comingUp = false

    fun on(state: ServerState): Outcome {
        if (state.ready) return Outcome.READY
        return when (state.phase) {
            Phase.STARTING, Phase.RUNNING, Phase.RESTARTING -> {
                comingUp = true
                Outcome.WAITING
            }
            Phase.STOPPING -> Outcome.WAITING
            Phase.STOPPED, Phase.FAILED -> if (comingUp) Outcome.NOT_STARTED else Outcome.WAITING
        }
    }
}
