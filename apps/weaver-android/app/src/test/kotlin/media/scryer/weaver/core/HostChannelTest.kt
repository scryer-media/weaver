// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.core

import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.json.JSONObject
import org.junit.Test

class HostChannelTest {
    private val host = "127.44.9.3"
    private fun line(json: String) = HostChannel.PREFIX + json

    @Test fun readyForThisHostOnly() {
        assertEquals(HostMessage.Ready(host, 9090), HostChannel.parse(line("""{"type":"ready","address":"127.44.9.3:9090"}"""), host))
        assertNull(HostChannel.parse(line("""{"type":"ready","address":"127.0.0.1:9090"}"""), host))
        assertNull(HostChannel.parse(line("""{"type":"ready","address":"0.0.0.0:9090"}"""), "0.0.0.0"))
        assertNull(HostChannel.parse(line("""{"type":"ready","address":"127.44.9.3:0"}"""), host))
        assertNull(HostChannel.parse(line("""{"type":"ready","address":"127.44.9.3:65536"}"""), host))
        assertNull(HostChannel.parse(line("""{"type":"ready","address":"127.44.9.3:+80"}"""), host))
        assertNull(HostChannel.parse(line("""{"type":"ready","address":"127.44.9.3"}"""), host))
    }

    @Test fun logTextAndMalformedLinesAreNotMessages() {
        assertNull(HostChannel.parse("""{"type":"setup_complete"}""", host))
        assertNull(HostChannel.parse("weaver_android {\"type\":\"setup_complete\"}", host))
        assertNull(HostChannel.parse(line("{not json"), host))
        assertNull(HostChannel.parse(line("""{"type":"reboot"}"""), host))
        assertNull(HostChannel.parse(line("""{"address":"127.44.9.3:1"}"""), host))
        assertNull(HostChannel.parse(line("[]"), host))
    }

    @Test fun setupCodeIsBounded() {
        assertEquals(HostMessage.SetupCode("AB12-CD34"), HostChannel.parse(line("""{"type":"setup_code","code":"AB12-CD34"}"""), host))
        assertNull(HostChannel.parse(line("""{"type":"setup_code","code":"a b"}"""), host))
        assertNull(HostChannel.parse(line("""{"type":"setup_code","code":""}"""), host))
        assertNull(HostChannel.parse(line("""{"type":"setup_code","code":"${"A".repeat(65)}"}"""), host))
        assertNull(HostChannel.parse(line("""{"type":"setup_code","code":7}"""), host))
        assertEquals(HostMessage.SetupComplete, HostChannel.parse(line("""{"type":"setup_complete"}"""), host))
    }

    @Test fun deviceSessionCarriesOneWholeToken() {
        val token = "0f".repeat(32)
        val message = HostChannel.parse(line("""{"type":"device_session","token":"$token"}"""), host)
        assertEquals(HostMessage.DeviceSession(DeviceToken(token)), message)
        assertTrue(token !in message.toString())
        for (bad in listOf("\"${token.dropLast(1)}\"", "\"${token}0\"", "\"${token.uppercase()}\"", "\"\"", "7", "null")) {
            assertNull(bad, HostChannel.parse(line("""{"type":"device_session","token":$bad}"""), host))
        }
        assertNull(HostChannel.parse(line("""{"type":"device_session"}"""), host))
    }

    @Test fun aDeviceSessionThatDidNotOpenSaysWhy() {
        assertEquals(
            HostMessage.DeviceSessionUnavailable(DeviceSessionFailure.RANDOM_UNAVAILABLE),
            HostChannel.parse(line("""{"type":"device_session_unavailable","reason":"random_unavailable"}"""), host),
        )
        assertNull(HostChannel.parse(line("""{"type":"device_session_unavailable","reason":"other"}"""), host))
        assertNull(HostChannel.parse(line("""{"type":"device_session_unavailable"}"""), host))
    }

    @Test fun activityNeedsWholeNonNegativeNumbers() {
        assertEquals(
            HostMessage.Activity(3, 1_000_000, 20, false),
            HostChannel.parse(line("""{"type":"activity","active":3,"down_bps":1000000,"up_bps":20,"paused":false}"""), host),
        )
        assertEquals(
            HostMessage.Activity(0, 9_000_000_000, 0, true),
            HostChannel.parse(line("""{"type":"activity","active":0,"down_bps":9000000000,"up_bps":0,"paused":true}"""), host),
        )
        for (bad in listOf(
            """"active":-1,"down_bps":0,"up_bps":0,"paused":false""",
            """"active":1.5,"down_bps":0,"up_bps":0,"paused":false""",
            """"active":"1","down_bps":0,"up_bps":0,"paused":false""",
            """"active":1,"down_bps":0,"up_bps":0,"paused":"no"""",
            """"active":1,"down_bps":0,"paused":false""",
            """"active":3000000000,"down_bps":0,"up_bps":0,"paused":false""",
            """"active":1,"down_bps":99999999999999999999,"up_bps":0,"paused":false""",
        )) {
            assertNull(bad, HostChannel.parse(line("""{"type":"activity",$bad}"""), host))
        }
    }

    @Test fun finishedCleansTheName() {
        val parsed = HostChannel.parse(line("""{"type":"finished","id":12,"name":"Show\u0007.S01\nE02","status":"partial"}"""), host)
        assertEquals(HostMessage.Finished(12, "Show.S01E02", FinishStatus.PARTIAL), parsed)
        val long = HostChannel.parse(line("""{"type":"finished","id":1,"name":"${"x".repeat(5000)}","status":"complete"}"""), host)
        assertTrue((long as HostMessage.Finished).name.length <= 1024)
        assertNull(HostChannel.parse(line("""{"type":"finished","id":1,"name":"a","status":"done"}"""), host))
        assertNull(HostChannel.parse(line("""{"type":"finished","id":-4,"name":"a","status":"failed"}"""), host))
        assertNull(HostChannel.parse(line("""{"type":"finished","id":1,"status":"failed"}"""), host))
    }

    @Test fun networkLineShape() {
        val text = HostChannel.networkLine(
            listOf(
                NetInterface("wlan0", "192.168.1.1", null, listOf(NetAddress("192.168.1.20", 24, deprecated = false, tentative = false))),
                NetInterface("rmnet0", null, "fe80::1", listOf(NetAddress("2001:db8::5", 64, deprecated = true, tentative = true))),
            ),
        )
        val record = JSONObject(text)
        assertEquals("network", record.getString("type"))
        val list = record.getJSONArray("interfaces")
        assertEquals(2, list.length())
        val wlan = list.getJSONObject(0)
        assertEquals("wlan0", wlan.getString("name"))
        assertEquals("192.168.1.1", wlan.getString("gateway_v4"))
        assertTrue(wlan.isNull("gateway_v6"))
        val address = wlan.getJSONArray("addresses").getJSONObject(0)
        assertEquals("192.168.1.20", address.getString("ip"))
        assertEquals(24, address.getInt("prefix"))
        val v6 = list.getJSONObject(1).getJSONArray("addresses").getJSONObject(0)
        assertTrue(v6.getBoolean("deprecated"))
        assertTrue(v6.getBoolean("tentative"))
        assertTrue(list.getJSONObject(1).isNull("gateway_v4"))
        assertTrue(!text.contains('\n'))
    }

    @Test fun wifiLineShape() {
        for (off in listOf(true, false)) {
            val line = JSONObject(HostChannel.wifiLine(off))
            assertEquals("wifi", line.getString("type"))
            assertEquals(off, line.get("off"))
        }
    }

    @Test fun storageLineShape() {
        val text = HostChannel.storageLine(
            listOf(
                StorageVolume("/storage/emulated/0/Android/media/media.scryer.weaver", "Internal shared storage"),
                StorageVolume("/storage/1A2B-3C4D/Android/media/media.scryer.weaver", "SD card \"A\""),
            ),
        )
        val record = JSONObject(text)
        assertEquals("storage", record.getString("type"))
        val list = record.getJSONArray("volumes")
        assertEquals(2, list.length())
        assertEquals("/storage/emulated/0/Android/media/media.scryer.weaver", list.getJSONObject(0).getString("path"))
        assertEquals("SD card \"A\"", list.getJSONObject(1).getString("label"))
        assertEquals(0, JSONObject(HostChannel.storageLine(emptyList())).getJSONArray("volumes").length())
        assertTrue(!text.contains('\n'))
    }
}
