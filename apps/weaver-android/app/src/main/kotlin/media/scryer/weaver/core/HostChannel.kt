// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import org.json.JSONArray
import org.json.JSONException
import org.json.JSONObject

/** One record the server writes on its stdout, after the channel prefix. */
sealed interface HostMessage {
    data class Ready(val host: String, val port: Int) : HostMessage
    data class SetupCode(val code: String) : HostMessage
    data object SetupComplete : HostMessage
    data class DeviceSession(val token: DeviceToken) : HostMessage
    data class DeviceSessionUnavailable(val reason: DeviceSessionFailure) : HostMessage
    data class Activity(val active: Int, val downBps: Long, val upBps: Long, val paused: Boolean) : HostMessage
    data class Finished(val id: Long, val name: String, val status: FinishStatus) : HostMessage
}

/** What makes the app's own web view the owner of the server it runs. Never written anywhere. */
data class DeviceToken(val value: String) {
    override fun toString(): String = "DeviceToken(****)"
}

/** Why the server opened no device session. Setup then asks for the code instead. */
enum class DeviceSessionFailure { RANDOM_UNAVAILABLE }

/** One volume's media folder, as the storage line names it. */
data class StorageVolume(val path: String, val label: String)

enum class FinishStatus { COMPLETE, PARTIAL, FAILED }

/**
 * The line protocol between the app and its server process.
 *
 * Every channel line is the prefix and one JSON object. Anything else on
 * stdout is log text. A line that does not parse, names an unknown type or
 * carries a value outside its bounds is dropped whole.
 */
object HostChannel {
    const val PREFIX = "WEAVER_ANDROID "

    /** Longest line the reader keeps; a longer one is discarded. */
    const val MAX_LINE_BYTES = 16 * 1024

    // The page takes a code of at most 32 characters from its address (setup-fragment.ts).
    private const val MAX_CODE_CHARS = 32
    private const val MAX_NAME_CHARS = 1024
    /** 32 bytes in lower-case hex. */
    private val DEVICE_TOKEN = Regex("[0-9a-f]{64}")
    private val CODE = Regex("[A-Za-z0-9-]{1,$MAX_CODE_CHARS}")

    /** Returns the record on a channel line, or null for log text and for anything malformed. */
    fun parse(line: String, expectedHost: String): HostMessage? {
        if (!line.startsWith(PREFIX)) return null
        val record = try {
            JSONObject(line.substring(PREFIX.length))
        } catch (_: JSONException) {
            return null
        }
        return try {
            when (record.optString("type")) {
                "ready" -> ready(record.getString("address"), expectedHost)
                "setup_code" -> record.getString("code").takeIf(CODE::matches)?.let(HostMessage::SetupCode)
                "setup_complete" -> HostMessage.SetupComplete
                "device_session" -> (record.get("token") as? String)?.takeIf(DEVICE_TOKEN::matches)
                    ?.let { HostMessage.DeviceSession(DeviceToken(it)) }
                "device_session_unavailable" -> when (record.get("reason")) {
                    "random_unavailable" -> HostMessage.DeviceSessionUnavailable(DeviceSessionFailure.RANDOM_UNAVAILABLE)
                    else -> null
                }
                "activity" -> activity(record)
                "finished" -> finished(record)
                else -> null
            }
        } catch (_: JSONException) {
            null
        }
    }

    /** `host:port`, accepted only for the loopback host this install bound. */
    fun ready(address: String, expectedHost: String): HostMessage.Ready? {
        val separator = address.lastIndexOf(':')
        if (separator <= 0) return null
        val host = address.substring(0, separator)
        val portText = address.substring(separator + 1)
        if (host != expectedHost || !Origins.isLoopbackV4(host)) return null
        if (portText.isEmpty() || portText.length > 5 || !portText.all { it in '0'..'9' }) return null
        val port = portText.toInt()
        return if (port in 1..65535) HostMessage.Ready(host, port) else null
    }

    private fun activity(record: JSONObject): HostMessage.Activity? {
        val active = strictLong(record, "active") ?: return null
        val down = strictLong(record, "down_bps") ?: return null
        val up = strictLong(record, "up_bps") ?: return null
        val paused = record.get("paused") as? Boolean ?: return null
        if (active > Int.MAX_VALUE) return null
        return HostMessage.Activity(active.toInt(), down, up, paused)
    }

    private fun finished(record: JSONObject): HostMessage.Finished? {
        val id = strictLong(record, "id") ?: return null
        val name = cleanText(record.get("name") as? String ?: return null, MAX_NAME_CHARS)
        val status = when (record.get("status")) {
            "complete" -> FinishStatus.COMPLETE
            "partial" -> FinishStatus.PARTIAL
            "failed" -> FinishStatus.FAILED
            else -> return null
        }
        return HostMessage.Finished(id, name, status)
    }

    /** A non-negative whole number; strings, fractions and negatives are refused. */
    private fun strictLong(record: JSONObject, key: String): Long? {
        return when (val value = record.get(key)) {
            is Int -> value.toLong()
            is Long -> value
            is java.math.BigInteger -> if (value.bitLength() < 63) value.toLong() else null
            else -> null
        }?.takeIf { it >= 0 }
    }

    /**
     * The storage line: the app's media folder on every mounted volume. The
     * server's folder browsing offers these as its starting places.
     */
    fun storageLine(volumes: List<StorageVolume>): String {
        val list = JSONArray()
        for (volume in volumes) list.put(JSONObject().put("path", volume.path).put("label", volume.label))
        return JSONObject().put("type", "storage").put("volumes", list).toString()
    }

    /** Whether the device keeps Weaver to Wi-Fi and is off it. */
    fun wifiLine(off: Boolean): String = JSONObject().put("type", "wifi").put("off", off).toString()

    /** The network snapshot line the app writes on the server's stdin. */
    fun networkLine(interfaces: List<NetInterface>): String {
        val list = JSONArray()
        for (iface in interfaces) {
            val addresses = JSONArray()
            for (address in iface.addresses) {
                addresses.put(
                    JSONObject()
                        .put("ip", address.ip)
                        .put("prefix", address.prefix)
                        .put("deprecated", address.deprecated)
                        .put("tentative", address.tentative),
                )
            }
            list.put(
                JSONObject()
                    .put("name", iface.name)
                    .put("gateway_v4", iface.gatewayV4 ?: JSONObject.NULL)
                    .put("gateway_v6", iface.gatewayV6 ?: JSONObject.NULL)
                    .put("addresses", addresses),
            )
        }
        return JSONObject().put("type", "network").put("interfaces", list).toString()
    }
}

/** Drops control characters and bounds the length of text shown to a person. */
fun cleanText(text: String, maxChars: Int): String {
    val out = StringBuilder(minOf(text.length, maxChars))
    for (ch in text) {
        if (out.length >= maxChars) break
        if (!Character.isISOControl(ch) && Character.getType(ch) != Character.FORMAT.toInt()) out.append(ch)
    }
    return out.toString().trim()
}
