// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.server

import android.Manifest
import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.content.Context
import android.content.Intent
import android.content.pm.PackageManager
import android.os.Build
import android.os.SystemClock
import media.scryer.weaver.R
import media.scryer.weaver.core.FinishStatus
import media.scryer.weaver.core.HostMessage
import media.scryer.weaver.core.NoticeGate
import media.scryer.weaver.core.Units
import media.scryer.weaver.ui.MainActivity

object Notifications {
    const val CHANNEL_SERVER = "server"
    const val CHANNEL_FINISHED = "finished"
    const val ID_SERVER = 1
    const val ID_STOPPED = 2
    private const val FINISHED_BASE = 1000

    fun createChannels(context: Context) {
        val manager = context.getSystemService(NotificationManager::class.java)
        manager.createNotificationChannel(
            NotificationChannel(CHANNEL_SERVER, context.getString(R.string.channel_server), NotificationManager.IMPORTANCE_LOW)
                .apply { setShowBadge(false) },
        )
        manager.createNotificationChannel(
            NotificationChannel(
                CHANNEL_FINISHED,
                context.getString(R.string.channel_finished),
                NotificationManager.IMPORTANCE_DEFAULT,
            ),
        )
    }

    private fun openApp(context: Context, requestCode: Int, device: Boolean): PendingIntent {
        val intent = Intent(context, MainActivity::class.java)
            .setAction(if (device) MainActivity.ACTION_SHOW_DEVICE else Intent.ACTION_MAIN)
            .addFlags(Intent.FLAG_ACTIVITY_NEW_TASK or Intent.FLAG_ACTIVITY_SINGLE_TOP)
        return PendingIntent.getActivity(
            context,
            requestCode,
            intent,
            PendingIntent.FLAG_IMMUTABLE or PendingIntent.FLAG_UPDATE_CURRENT,
        )
    }

    /** Speed-only changes repost at most this often; a change of state posts at once. */
    private const val SPEED_REPOST_MS = 10_000L
    private val gate = NoticeGate(SPEED_REPOST_MS)

    private fun content(context: Context, state: ServerState): Pair<String, String> {
        val title: String
        val text: String
        when (state.phase) {
            Phase.STARTING -> {
                title = context.getString(R.string.state_starting)
                text = context.getString(R.string.detail_starting)
            }
            Phase.STOPPING -> {
                title = context.getString(R.string.state_stopping)
                text = context.getString(R.string.detail_stopping)
            }
            Phase.RESTARTING -> {
                title = context.getString(R.string.state_restarting)
                text = state.error.orEmpty()
            }
            else -> {
                title = context.getString(R.string.state_running)
                text = activityText(context, state)
            }
        }
        return title to text
    }

    private fun key(state: ServerState, title: String): String {
        val activity = state.activity
        return "${state.phase}|$title|${activity?.active ?: -1}|${activity?.paused ?: false}|${state.offWifi}"
    }

    private fun build(context: Context, title: String, text: String): Notification {
        val stop = PendingIntent.getService(
            context,
            0,
            Intent(context, WeaverService::class.java).setAction(WeaverService.ACTION_STOP),
            PendingIntent.FLAG_IMMUTABLE,
        )
        val stopAction = Notification.Action.Builder(null, context.getString(R.string.action_stop), stop)
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) stopAction.setAuthenticationRequired(true)
        val builder = Notification.Builder(context, CHANNEL_SERVER)
            .setSmallIcon(R.drawable.ic_stat_weaver)
            .setContentTitle(title)
            .setContentText(text)
            .setOnlyAlertOnce(true)
            .setShowWhen(false)
            .setOngoing(true)
            .setCategory(Notification.CATEGORY_SERVICE)
            .setContentIntent(openApp(context, 0, device = false))
            .addAction(Notification.Action.Builder(null, context.getString(R.string.action_open), openApp(context, 1, false)).build())
            .addAction(stopAction.build())
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
            builder.setForegroundServiceBehavior(Notification.FOREGROUND_SERVICE_IMMEDIATE)
        }
        return builder.build()
    }

    fun activityText(context: Context, state: ServerState): String {
        if (state.offWifi) return context.getString(R.string.activity_off_wifi)
        val activity = state.activity
        if (activity == null || activity.active == 0) {
            return context.getString(if (activity?.paused == true) R.string.activity_paused else R.string.activity_idle)
        }
        val speeds = context.getString(R.string.activity_speeds, Units.rate(activity.downBps), Units.rate(activity.upBps))
        val count = context.resources.getQuantityString(R.plurals.activity_active, activity.active, activity.active)
        return if (activity.paused) context.getString(R.string.activity_paused_with, count) else "$count · $speeds"
    }

    fun finished(context: Context, message: HostMessage.Finished) {
        if (!allowed(context)) return
        val status = when (message.status) {
            FinishStatus.COMPLETE -> R.string.finished_complete
            FinishStatus.PARTIAL -> R.string.finished_partial
            FinishStatus.FAILED -> R.string.finished_failed
        }
        val notification = Notification.Builder(context, CHANNEL_FINISHED)
            .setSmallIcon(R.drawable.ic_stat_weaver)
            .setContentTitle(context.getString(status))
            .setContentText(message.name)
            .setAutoCancel(true)
            .setCategory(Notification.CATEGORY_STATUS)
            .setContentIntent(openApp(context, 2, device = false))
            .build()
        val id = FINISHED_BASE + (message.id % 1_000_000).toInt()
        context.getSystemService(NotificationManager::class.java).notify(id, notification)
    }

    fun stopped(context: Context, reason: String) {
        if (!allowed(context)) return
        val notification = Notification.Builder(context, CHANNEL_SERVER)
            .setSmallIcon(R.drawable.ic_stat_weaver)
            .setContentTitle(context.getString(R.string.state_failed))
            .setContentText(reason)
            .setAutoCancel(true)
            .setContentIntent(openApp(context, 3, device = true))
            .build()
        context.getSystemService(NotificationManager::class.java).notify(ID_STOPPED, notification)
    }

    fun clearStopped(context: Context) {
        context.getSystemService(NotificationManager::class.java).cancel(ID_STOPPED)
    }

    /** Posts [state] if it is due. Returns when to call again for a change held back, or null. */
    fun update(context: Context, state: ServerState): Long? {
        if (!allowed(context)) return null
        val (title, text) = content(context, state)
        val now = SystemClock.elapsedRealtime()
        if (!gate.shouldPost(key(state, title), text, now)) return gate.heldForMs(text, now)
        context.getSystemService(NotificationManager::class.java).notify(ID_SERVER, build(context, title, text))
        return null
    }

    /** The notification handed to startForeground; recorded so an identical update is not posted again. */
    fun foreground(context: Context, state: ServerState): Notification {
        val (title, text) = content(context, state)
        gate.record(key(state, title), text, SystemClock.elapsedRealtime())
        return build(context, title, text)
    }

    /** The ongoing notification was removed; the next update posts whatever it carries. */
    fun serverRemoved() = gate.reset()

    private fun allowed(context: Context): Boolean =
        Build.VERSION.SDK_INT < Build.VERSION_CODES.TIRAMISU ||
            context.checkSelfPermission(Manifest.permission.POST_NOTIFICATIONS) == PackageManager.PERMISSION_GRANTED
}
