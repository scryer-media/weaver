// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.server

import java.io.BufferedReader
import java.io.InputStream
import java.io.InputStreamReader
import java.io.OutputStream
import java.io.PipedInputStream
import java.io.PipedOutputStream
import java.util.Collections
import java.util.concurrent.CountDownLatch
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import media.scryer.weaver.core.HostChannel
import media.scryer.weaver.core.HostMessage
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Test

/**
 * Drives ServerProcess against a fake process whose pipes the test holds,
 * so every wait is on an event the code under test produces.
 */
class ServerProcessTest {
    private class FakeProcess : Process() {
        val stdout = PipedOutputStream()
        val stderr = PipedOutputStream()
        private val stdoutIn = PipedInputStream(stdout, 64 * 1024)
        private val stderrIn = PipedInputStream(stderr, 64 * 1024)
        private val stdinIn = PipedInputStream(64 * 1024)
        private val stdinOut = PipedOutputStream(stdinIn)
        val stdinLines = BufferedReader(InputStreamReader(stdinIn, Charsets.UTF_8))
        private val exit = CountDownLatch(1)
        @Volatile private var status = 0
        val signals: MutableList<String> = Collections.synchronizedList(ArrayList())

        /** When set, SIGTERM is ignored, as by a server that hangs on shutdown. */
        @Volatile var ignoresTerm = false

        fun exitWith(code: Int) {
            status = code
            stdout.close()
            stderr.close()
            exit.countDown()
        }

        override fun getOutputStream(): OutputStream = stdinOut
        override fun getInputStream(): InputStream = stdoutIn
        override fun getErrorStream(): InputStream = stderrIn
        override fun waitFor(): Int {
            exit.await()
            return status
        }
        override fun waitFor(timeout: Long, unit: TimeUnit): Boolean {
            // The grace period is the code's own bound; the fake answers at once.
            return exit.count == 0L
        }
        override fun exitValue(): Int = if (exit.count == 0L) status else throw IllegalThreadStateException()
        override fun destroy() {
            signals += "TERM"
            if (!ignoresTerm) exitWith(143)
        }
        override fun destroyForcibly(): Process {
            signals += "KILL"
            exitWith(137)
            return this
        }
    }

    private class Recorder : ServerProcess.Events {
        val messages = LinkedBlockingQueue<HostMessage>()
        val logs = LinkedBlockingQueue<String>()
        val exits = LinkedBlockingQueue<Int>()
        override fun onMessage(message: HostMessage) { messages.put(message) }
        override fun onLog(line: String) { logs.put(line) }
        override fun onExit(status: Int) { exits.put(status) }
    }

    private val host = "127.9.8.7"

    @Test fun parsesChannelLinesAndPassesLogText() {
        val fake = FakeProcess()
        val events = Recorder()
        ServerProcess(fake, host, events).start()
        fake.stdout.write("starting up\n".toByteArray())
        fake.stdout.write((HostChannel.PREFIX + """{"type":"ready","address":"127.9.8.7:4321"}""" + "\n").toByteArray())
        fake.stdout.write((HostChannel.PREFIX + """{"type":"ready","address":"127.0.0.1:4321"}""" + "\n").toByteArray())
        fake.stdout.write((HostChannel.PREFIX + """{"type":"setup_code","code":"ZZ99"}""" + "\n").toByteArray())
        fake.stdout.write(("x".repeat(HostChannel.MAX_LINE_BYTES * 2) + "\nafter\n").toByteArray())
        fake.stderr.write((HostChannel.PREFIX + """{"type":"setup_complete"}""" + "\nwarn\n").toByteArray())
        fake.stdout.flush()
        fake.stderr.flush()

        assertEquals(HostMessage.Ready(host, 4321), events.messages.take())
        assertEquals(HostMessage.SetupCode("ZZ99"), events.messages.take())
        fake.exitWith(3)
        assertEquals(3, events.exits.take())
        // The forged ready line, the overlong line and the stderr channel line
        // are neither messages nor log text.
        assertTrue(events.messages.isEmpty())
        val logs = events.logs.toList()
        assertEquals(setOf("starting up", "after", "warn"), logs.toSet())
    }

    @Test fun writesQueuedLinesToStdin() {
        val fake = FakeProcess()
        val events = Recorder()
        val server = ServerProcess(fake, host, events)
        server.start()
        server.send("""{"type":"network","interfaces":[]}""")
        server.send("second")
        assertEquals("""{"type":"network","interfaces":[]}""", fake.stdinLines.readLine())
        assertEquals("second", fake.stdinLines.readLine())
        fake.exitWith(0)
        assertEquals(0, events.exits.take())
    }

    @Test fun terminateSendsTermFirst() {
        val fake = FakeProcess()
        val events = Recorder()
        val server = ServerProcess(fake, host, events)
        server.start()
        server.terminate(graceMs = 25_000)
        assertEquals(143, events.exits.take())
        assertEquals(listOf("TERM"), fake.signals.toList())
    }

    @Test fun terminateKillsAServerThatIgnoresTerm() {
        val fake = FakeProcess().apply { ignoresTerm = true }
        val events = Recorder()
        val server = ServerProcess(fake, host, events)
        server.start()
        server.terminate(graceMs = 25_000)
        assertEquals(137, events.exits.take())
        assertEquals(listOf("TERM", "KILL"), fake.signals.toList())
    }
}
