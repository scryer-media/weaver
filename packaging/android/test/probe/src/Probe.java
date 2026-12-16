// SPDX-License-Identifier: GPL-3.0-or-later
package media.scryer.weaver.netprobe;

import android.app.Activity;
import android.os.Bundle;
import android.util.Log;

import java.io.BufferedReader;
import java.io.File;
import java.io.InputStreamReader;

/** Runs the bundled probe (or, with extra tool=fstest, the storage test on the media folder) in this app's sandbox and logs each line it prints. */
public final class Probe extends Activity {
    @Override protected void onCreate(Bundle state) {
        super.onCreate(state);
        new Thread(() -> {
            String tool = getIntent().getStringExtra("tool");
            File binary = new File(getApplicationInfo().nativeLibraryDir, "fstest".equals(tool) ? "libfstest.so" : "libnetprobe.so");
            try {
                ProcessBuilder builder = new ProcessBuilder(binary.toString());
                if ("fstest".equals(tool)) {
                    File folder = new File(getExternalMediaDirs()[0], "fstest");
                    folder.mkdirs();
                    builder.command(binary.toString(), folder.toString());
                }
                Process child = builder.redirectErrorStream(true).start();
                try (BufferedReader lines = new BufferedReader(new InputStreamReader(child.getInputStream()))) {
                    for (String line; (line = lines.readLine()) != null;) Log.i("WeaverNetProbe", line);
                }
                Log.i("WeaverNetProbe", "done exit=" + child.waitFor());
            } catch (Exception error) {
                Log.i("WeaverNetProbe", "done error=" + error);
            }
            finish();
        }, "probe").start();
    }
}
