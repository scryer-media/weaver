// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.server

import android.app.Service
import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import android.content.IntentFilter
import android.content.pm.ServiceInfo
import android.net.wifi.WifiManager
import android.os.Build
import android.os.Handler
import android.os.IBinder
import android.os.Looper
import android.os.PowerManager
import android.os.SystemClock
import androidx.core.content.ContextCompat
import java.io.File
import java.io.IOException
import java.security.GeneralSecurityException
import java.util.concurrent.Executors
import java.util.concurrent.RejectedExecutionException
import media.scryer.weaver.R
import media.scryer.weaver.WeaverApplication
import media.scryer.weaver.core.CrashBackoff
import media.scryer.weaver.core.HostChannel
import media.scryer.weaver.core.HostMessage
import media.scryer.weaver.core.LogRedaction
import media.scryer.weaver.core.NetInterface
import media.scryer.weaver.core.Origins
import media.scryer.weaver.core.StorageVolume

/**
 * Runs the Weaver server as a child process for as long as the person wants
 * it running, in the foreground, and keeps the shared model current.
 */
class WeaverService : Service() {
    private val main = Handler(Looper.getMainLooper())
    private val worker = Executors.newSingleThreadExecutor { Thread(it, "weaver-service").apply { isDaemon = true } }
    private lateinit var app: WeaverApplication
    private lateinit var network: NetworkWatcher
    private var process: ServerProcess? = null
    private var generation = 0
    private var stopping = false

    /** A start asked for while a stop is still finishing; honoured once it has. */
    private var startAfterStop = false
    private var readyAt = 0L
    private val backoff = CrashBackoff()
    private val restart = Runnable { begin() }
    private val notified = object : LinkedHashMap<Long, Unit>(64, 0.75f, false) {
        override fun removeEldestEntry(eldest: MutableMap.MutableEntry<Long, Unit>?) = size > MAX_NOTIFIED
    }
    private val logTail = ArrayDeque<String>()
    private var wakeLock: PowerManager.WakeLock? = null
    private var wifiLock: WifiManager.WifiLock? = null
    private var multicastLock: WifiManager.MulticastLock? = null
    private var locksHeld = false
    private val rearmWake = object : Runnable {
        override fun run() {
            if (!locksHeld) return
            wakeLock?.acquire(WAKE_TIMEOUT_MS)
            main.postDelayed(this, WAKE_REARM_MS)
        }
    }
    private val heldNotice = Runnable { updateNotice() }
    private var volumesWatched = false
    private val volumes = object : BroadcastReceiver() {
        override fun onReceive(context: Context, intent: Intent) = sendStorage()
    }

    override fun onBind(intent: Intent?): IBinder? = null

    override fun onCreate() {
        super.onCreate()
        app = WeaverApplication.of(this)
        network = NetworkWatcher(this, main, ::sendNetwork, ::sendWifi)
        app.settings.onWifiOnlyChanged = ::sendWifi
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        when (intent?.action) {
            ACTION_STOP -> {
                requestStop()
                return START_NOT_STICKY
            }
            ACTION_START -> Unit
            null -> if (!app.settings.wantsRunning) {
                stopSelf(startId)
                return START_NOT_STICKY
            }
            else -> {
                stopSelf(startId)
                return START_NOT_STICKY
            }
        }
        goForeground()
        if (app.model.state.phase == Phase.STOPPING) {
            startAfterStop = true
        } else if (!app.model.state.running) {
            startFresh()
        }
        return START_STICKY
    }

    private fun goForeground() {
        val notification = Notifications.foreground(this, app.model.state.copy(phase = phaseForNotice()))
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.UPSIDE_DOWN_CAKE) {
            startForeground(Notifications.ID_SERVER, notification, ServiceInfo.FOREGROUND_SERVICE_TYPE_SPECIAL_USE)
        } else {
            startForeground(Notifications.ID_SERVER, notification)
        }
    }

    private fun phaseForNotice(): Phase = app.model.state.phase.let { if (it == Phase.STOPPED || it == Phase.FAILED) Phase.STARTING else it }

    private fun startFresh() {
        app.settings.wantsRunning = true
        backoff.reset()
        Notifications.clearStopped(this)
        begin()
    }

    private fun begin() {
        main.removeCallbacks(restart)
        stopping = false
        readyAt = 0
        val run = ++generation
        app.model.update { it.copy(phase = Phase.STARTING, origin = null, setupCode = null, deviceToken = null, activity = null, restartInMs = null) }
        network.start()
        watchVolumes(true)
        val host = Origins.HOST
        val storage = app.settings.storageRoot
        val off = offWifi
        app.settings.foldersSeeded = true
        worker.execute {
            val started = try {
                Result.success(launch(host, storage, off))
            } catch (error: IOException) {
                Result.failure(error)
            } catch (error: GeneralSecurityException) {
                Result.failure(error)
            } catch (error: SecurityException) {
                Result.failure(error)
            }
            main.post { attach(run, host, started) }
        }
    }

    /** Builds the environment and starts the binary. Runs on the worker thread. */
    private fun launch(host: String, storage: String?, offWifi: Boolean): Process {
        val binary = File(applicationInfo.nativeLibraryDir, "libweaver.so")
        if (!binary.canExecute()) throw MissingBinaryException()
        val media = Storage.resolve(this, storage)
        // Named in full, so the data folder Weaver shows is a real path.
        val config = File(filesDir, "weaver.toml").path
        val builder = ProcessBuilder(binary.path, "--config", config, "serve").directory(filesDir)
        val env = builder.environment()
        env["HOME"] = filesDir.path
        env["TMPDIR"] = cacheDir.path
        env["WEAVER_HTTP_BIND_ADDRESS"] = host
        env["WEAVER_ACCESS_MODE"] = "authenticated"
        env["WEAVER_DEVICE_SESSION"] = "1"
        env["WEAVER_LOG_FORMAT"] = "json"
        env["WEAVER_LOG_FILE"] = logFile(this).path
        env["WEAVER_INTERMEDIATE_DIR"] = File(media, "incomplete").path
        env["WEAVER_COMPLETE_DIR"] = File(media, "complete").path
        env["WEAVER_ANDROID_OFF_WIFI"] = if (offWifi) "1" else "0"
        env["SSL_CERT_FILE"] = TrustStore.snapshot(filesDir).toString()
        return builder.start()
    }

    /**
     * Ends a child nobody will supervise. A launch can finish after
     * [onDestroy] has shut the worker down; the child is then ended here.
     */
    private fun discard(child: Process) {
        try {
            worker.execute { child.destroyForcibly() }
        } catch (_: RejectedExecutionException) {
            child.destroyForcibly()
        }
    }

    private fun attach(run: Int, host: String, started: Result<Process>) {
        if (run != generation) {
            started.getOrNull()?.let(::discard)
            return
        }
        val child = started.getOrElse { error ->
            fail(
                when (error) {
                    is MissingBinaryException -> getString(R.string.error_missing_binary)
                    is GeneralSecurityException -> getString(R.string.error_certificates)
                    else -> getString(R.string.error_start, error.message.orEmpty())
                },
            )
            return
        }
        if (stopping) {
            discard(child)
            finishStopped()
            return
        }
        val supervised = ServerProcess(child, host, object : ServerProcess.Events {
            override fun onMessage(message: HostMessage) {
                main.post { if (run == generation) handle(message) }
            }

            override fun onLog(line: String) {
                synchronized(logTail) {
                    logTail.addLast(line)
                    while (logTail.size > LOG_TAIL) logTail.removeFirst()
                }
            }

            override fun onExit(status: Int) {
                main.post { if (run == generation) exited(status) }
            }
        })
        process = supervised
        supervised.start()
        supervised.send(HostChannel.networkLine(network.current))
        sendWifi()
        sendStorage()
    }

    private fun handle(message: HostMessage) {
        when (message) {
            is HostMessage.Ready -> {
                if (stopping) return
                readyAt = SystemClock.elapsedRealtime()
                app.model.update { it.copy(phase = Phase.RUNNING, origin = Origins.origin(message.host, message.port), error = null) }
                // A re-exec keeps the pipes but starts a fresh reader on the other end.
                process?.send(HostChannel.networkLine(network.current))
                sendWifi()
                sendStorage()
            }
            is HostMessage.SetupCode -> app.model.update { it.copy(setupCode = message.code) }
            is HostMessage.DeviceSession -> if (!stopping) app.model.update { it.copy(deviceToken = message.token) }
            // The server asks for the setup code it sends instead.
            is HostMessage.DeviceSessionUnavailable -> app.model.update { it.copy(deviceToken = null) }
            HostMessage.SetupComplete -> app.model.update { it.copy(setupCode = null) }
            is HostMessage.Activity -> {
                app.model.update { it.copy(activity = message) }
                holdLocks(message.active > 0)
            }
            is HostMessage.Finished -> {
                if (notified.put(message.id, Unit) == null) Notifications.finished(this, message)
            }
        }
        if (message !is HostMessage.Finished && message !is HostMessage.SetupCode) {
            updateNotice()
        }
    }

    private fun sendNetwork(snapshot: List<NetInterface>) {
        process?.send(HostChannel.networkLine(snapshot))
    }

    /** Not on Wi-Fi as far as Android has said, with Weaver kept to it. */
    private val offWifi: Boolean get() = app.settings.wifiOnly && !network.onWifi

    private fun sendWifi() {
        val running = process ?: return
        val off = offWifi
        running.send(HostChannel.wifiLine(off))
        if (app.model.state.offWifi == off) return
        app.model.update { it.copy(offWifi = off) }
        updateNotice()
    }

    /** Sends every mounted volume's media folder; the list replaces the last one whole. */
    private fun sendStorage() {
        val run = generation
        worker.execute {
            val line = HostChannel.storageLine(Storage.options(this).map { StorageVolume(it.root.path, it.label) })
            main.post { if (run == generation) process?.send(line) }
        }
    }

    private fun watchVolumes(on: Boolean) {
        if (on == volumesWatched) return
        volumesWatched = on
        if (on) {
            val filter = IntentFilter().apply {
                addAction(Intent.ACTION_MEDIA_MOUNTED)
                addAction(Intent.ACTION_MEDIA_UNMOUNTED)
                addAction(Intent.ACTION_MEDIA_REMOVED)
                addAction(Intent.ACTION_MEDIA_BAD_REMOVAL)
                addAction(Intent.ACTION_MEDIA_EJECT)
                addDataScheme("file")
            }
            ContextCompat.registerReceiver(this, volumes, filter, ContextCompat.RECEIVER_NOT_EXPORTED)
        } else {
            unregisterReceiver(volumes)
        }
    }

    private fun exited(status: Int) {
        process = null
        holdLocks(false)
        if (stopping) {
            finishStopped()
            return
        }
        val healthy = readyAt > 0 && SystemClock.elapsedRealtime() - readyAt >= CrashBackoff.HEALTHY_RUN_MS
        val reason = getString(R.string.error_exit, status)
        val delay = backoff.onUnexpectedExit(healthy)
        if (delay == null) {
            fail(getString(R.string.error_gave_up, reason))
            return
        }
        app.model.update {
            it.copy(phase = Phase.RESTARTING, origin = null, setupCode = null, deviceToken = null, activity = null, error = reason, restartInMs = delay)
        }
        updateNotice()
        main.postDelayed(restart, delay)
    }

    private fun requestStop() {
        startAfterStop = false
        app.settings.wantsRunning = false
        main.removeCallbacks(restart)
        stopping = true
        val running = process
        if (running == null) {
            if (app.model.state.phase == Phase.STARTING) {
                app.model.update { it.copy(phase = Phase.STOPPING, origin = null, setupCode = null, deviceToken = null) }
            } else {
                finishStopped()
            }
            return
        }
        app.model.update { it.copy(phase = Phase.STOPPING, origin = null, setupCode = null, deviceToken = null, activity = null) }
        updateNotice()
        worker.execute { running.terminate(GRACE_MS) }
    }

    private fun finishStopped() {
        generation++
        app.model.update { ServerState(phase = Phase.STOPPED) }
        if (startAfterStop) {
            startAfterStop = false
            startFresh()
            return
        }
        shutDown()
    }

    private fun fail(reason: String) {
        generation++
        val tail = synchronized(logTail) { logTail.toList() }
        val secrets = listOfNotNull(app.model.state.deviceToken?.value)
        val log = tail.mapNotNull { LogRedaction.redact(it, secrets) }.takeLast(LOG_SHOWN)
        app.model.update { ServerState(phase = Phase.FAILED, error = reason, recentLog = log) }
        Notifications.stopped(this, reason)
        shutDown()
    }

    /** Posts the ongoing notification, or comes back for a change held back for now. */
    private fun updateNotice() {
        main.removeCallbacks(heldNotice)
        Notifications.update(this, app.model.state)?.let { main.postDelayed(heldNotice, it) }
    }

    /** The ongoing notification is gone, and no held change may bring it back. */
    private fun forgetNotice() {
        main.removeCallbacks(heldNotice)
        Notifications.serverRemoved()
    }

    private fun shutDown() {
        holdLocks(false)
        network.stop()
        watchVolumes(false)
        stopForeground(STOP_FOREGROUND_REMOVE)
        forgetNotice()
        stopSelf()
    }

    /**
     * Partial wake and Wi-Fi locks, and the one that lets multicast in from
     * Wi-Fi for local peer discovery, held for as long as the last activity
     * report says something is active. The server reports only on change, so
     * the wake lock's timeout is re-armed from here before it can lapse.
     */
    private fun holdLocks(active: Boolean) {
        if (active) {
            val wake = wakeLock ?: getSystemService(PowerManager::class.java)
                .newWakeLock(PowerManager.PARTIAL_WAKE_LOCK, "weaver:active")
                .apply { setReferenceCounted(false) }
                .also { wakeLock = it }
            if (!locksHeld) {
                locksHeld = true
                wake.acquire(WAKE_TIMEOUT_MS)
                main.postDelayed(rearmWake, WAKE_REARM_MS)
            }
            val wifi = wifiLock ?: applicationContext.getSystemService(WifiManager::class.java)
                ?.let { createWifiLock(it) }
                ?.apply { setReferenceCounted(false) }
                ?.also { wifiLock = it }
            if (wifi != null && !wifi.isHeld) wifi.acquire()
            val multicast = multicastLock ?: applicationContext.getSystemService(WifiManager::class.java)
                ?.createMulticastLock("weaver:peers")
                ?.apply { setReferenceCounted(false) }
                ?.also { multicastLock = it }
            if (multicast != null && !multicast.isHeld) multicast.acquire()
        } else {
            locksHeld = false
            main.removeCallbacks(rearmWake)
            wakeLock?.takeIf { it.isHeld }?.release()
            wifiLock?.takeIf { it.isHeld }?.release()
            multicastLock?.takeIf { it.isHeld }?.release()
        }
    }

    private fun createWifiLock(manager: WifiManager): WifiManager.WifiLock {
        val mode = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.UPSIDE_DOWN_CAKE) {
            WifiManager.WIFI_MODE_FULL_LOW_LATENCY
        } else {
            @Suppress("DEPRECATION")
            WifiManager.WIFI_MODE_FULL_HIGH_PERF
        }
        return manager.createWifiLock(mode, "weaver:active")
    }

    override fun onDestroy() {
        app.settings.onWifiOnlyChanged = null
        main.removeCallbacks(restart)
        generation++
        process?.let { running -> worker.execute { running.terminate(GRACE_MS) } }
        process = null
        holdLocks(false)
        network.stop()
        watchVolumes(false)
        forgetNotice()
        if (app.model.state.phase != Phase.FAILED) app.model.update { ServerState(phase = Phase.STOPPED) }
        worker.shutdown()
        super.onDestroy()
    }

    private class MissingBinaryException : IOException("missing binary")

    companion object {
        const val ACTION_START = "media.scryer.weaver.action.START"
        const val ACTION_STOP = "media.scryer.weaver.action.STOP"
        private const val GRACE_MS = 25_000L
        private const val MAX_NOTIFIED = 512
        private const val LOG_TAIL = 400
        private const val LOG_SHOWN = 40

        private const val WAKE_TIMEOUT_MS = 30 * 60 * 1000L

        /** Well inside the timeout, so the lock never lapses between re-arms. */
        private const val WAKE_REARM_MS = 20 * 60 * 1000L

        fun logFile(context: Context) = File(context.filesDir, "weaver.log")

        fun start(context: Context) {
            context.startForegroundService(Intent(context, WeaverService::class.java).setAction(ACTION_START))
        }

        fun stop(context: Context) {
            context.startService(Intent(context, WeaverService::class.java).setAction(ACTION_STOP))
        }
    }
}
