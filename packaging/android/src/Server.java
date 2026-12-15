// SPDX-License-Identifier: GPL-3.0-or-later
package media.scryer.weaver;

import android.app.Notification;
import android.app.NotificationChannel;
import android.app.NotificationManager;
import android.app.PendingIntent;
import android.app.Service;
import android.content.Intent;
import android.os.Handler;
import android.os.IBinder;
import android.os.Looper;

import org.json.JSONException;
import org.json.JSONObject;

import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.util.Map;

public final class Server extends Service {
    static final String STOP = "media.scryer.weaver.STOP";
    private static final String CHANNEL = "server";

    // The service and launcher publish state on the application main thread.
    static boolean active;
    static boolean stopping;
    static String status = "Server stopped";
    static String url;
    static String setupCode;
    static Runnable onChange;
    private Process child;
    private int generation;
    private final Handler main = new Handler(Looper.getMainLooper());

    @Override public IBinder onBind(Intent intent) { return null; }

    @Override public int onStartCommand(Intent intent, int flags, int startId) {
        if (intent != null && STOP.equals(intent.getAction())) {
            requestStop();
            return START_NOT_STICKY;
        }
        if (active) return START_NOT_STICKY;
        NotificationManager manager = getSystemService(NotificationManager.class);
        manager.createNotificationChannel(new NotificationChannel(CHANNEL, "Weaver server",
            NotificationManager.IMPORTANCE_LOW));
        active = true;
        update("Starting Weaver…");
        startForeground(1, notification());
        int run = ++generation;
        new Thread(() -> prepare(run), "weaver-start").start();
        return START_NOT_STICKY;
    }

    private Notification notification() {
        PendingIntent launcher = PendingIntent.getActivity(this, 0, new Intent(this, Launcher.class),
            PendingIntent.FLAG_IMMUTABLE);
        Notification.Builder notice = new Notification.Builder(this, CHANNEL)
            .setSmallIcon(android.R.drawable.stat_sys_download)
            .setContentTitle("Weaver server").setContentText(status)
            .setOnlyAlertOnce(true).setShowWhen(false).setContentIntent(launcher).setOngoing(true);
        if (url != null) {
            Intent browser = new Intent(Intent.ACTION_VIEW, android.net.Uri.parse(url));
            notice.addAction(new Notification.Action.Builder(null, "Open Weaver",
                PendingIntent.getActivity(this, 1, browser, PendingIntent.FLAG_IMMUTABLE)).build());
        }
        PendingIntent stop = PendingIntent.getService(this, 0, new Intent(this, Server.class).setAction(STOP),
            PendingIntent.FLAG_IMMUTABLE);
        Notification.Action.Builder stopAction = new Notification.Action.Builder(null, "Stop server", stop);
        if (android.os.Build.VERSION.SDK_INT >= 31) stopAction.setAuthenticationRequired(true);
        return notice.addAction(stopAction.build()).build();
    }

    private void prepare(int run) {
        File binary = new File(getApplicationInfo().nativeLibraryDir, "libweaver.so");
        // Keep the URL and browser storage valid when Weaver re-execs itself.
        ProcessBuilder builder = new ProcessBuilder(binary.toString(), "serve");
        builder.directory(getFilesDir()).redirectErrorStream(true);
        Map<String, String> env = builder.environment();
        env.put("HOME", getFilesDir().toString());
        env.put("TMPDIR", getCacheDir().toString());
        env.put("WEAVER_HTTP_BIND_ADDRESS", browserHost());
        env.put("WEAVER_ACCESS_MODE", "authenticated");
        env.put("WEAVER_REQUIRE_SETUP_CODE", "1");
        env.put("WEAVER_LOG_FORMAT", "json");
        env.put("WEAVER_LOG_FILE", new File(getFilesDir(), "weaver.log").toString());
        File[] media = getExternalMediaDirs();
        if (media.length > 0 && media[0] != null) {
            env.put("WEAVER_COMPLETE_DIR", new File(media[0], "complete").toString());
        }
        try {
            env.put("SSL_CERT_FILE", TrustStore.snapshot(getFilesDir()).toString());
        } catch (IOException | java.security.GeneralSecurityException error) {
            main.post(() -> {
                if (run == generation) finishRun("Could not read Android certificates");
            });
            return;
        }
        main.post(() -> {
            if (run != generation) return;
            try {
                child = builder.start();
                Process worker = child;
                new Thread(() -> supervise(worker), "weaver-output").start();
            } catch (IOException error) {
                finishRun("Could not start Weaver: " + error.getMessage());
            }
        });
    }

    // Browser cookies are scoped to the host across all ports. Give this
    // installation its own loopback host, stable across restarts.
    private String browserHost() {
        android.content.SharedPreferences prefs = getSharedPreferences("launcher", MODE_PRIVATE);
        String saved = prefs.getString("host", null);
        if (saved != null) return saved;
        java.security.SecureRandom random = new java.security.SecureRandom();
        String host = "127." + (1 + random.nextInt(254)) + "." + random.nextInt(256)
            + "." + (1 + random.nextInt(254));
        prefs.edit().putString("host", host).apply();
        return host;
    }

    private void supervise(Process worker) {
        String result;
        try (BufferedReader lines = new BufferedReader(new InputStreamReader(worker.getInputStream()))) {
            for (String line; (line = lines.readLine()) != null;) {
                if (line.startsWith("WEAVER_ANDROID_READY=")) {
                    serverReady(worker, line.substring("WEAVER_ANDROID_READY=".length()));
                } else if (line.equals("WEAVER_ANDROID_SETUP_COMPLETE")) {
                    setSetupCode(worker, null);
                } else if (line.contains("\"setup_code\"")) {
                    inspectStartup(worker, line);
                }
            }
        } catch (IOException error) {
            // Android may close the read end as part of Process.destroy().
            worker.destroy();
        }
        try {
            result = "Server exited with status " + worker.waitFor();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            worker.destroy();
            result = "Server supervision interrupted";
        }
        String ended = result;
        main.post(() -> {
            if (child == worker) finishRun(stopping ? "Server stopped" : ended);
        });
    }

    private void inspectStartup(Process worker, String line) {
        try {
            JSONObject record = new JSONObject(line);
            JSONObject fields = record.getJSONObject("fields");
            if ("weaver::setup".equals(record.optString("target")) && fields.has("setup_code")) {
                setSetupCode(worker, fields.getString("setup_code"));
            }
        } catch (JSONException ignored) {
            // A native library can write plain text to stderr.
        }
    }

    private void setSetupCode(Process worker, String code) {
        main.post(() -> {
            if (child == worker && !stopping) {
                setupCode = code;
                update(status);
            }
        });
    }

    private void serverReady(Process worker, String address) {
        int separator = address.lastIndexOf(':');
        if (separator < 0 || !address.substring(0, separator).equals(browserHost())
                || !address.substring(separator + 1).matches("[0-9]{1,5}")) return;
        main.post(() -> {
            if (child == worker && !stopping) {
                url = "http://" + address + "/";
                update("Weaver is running");
                getSystemService(NotificationManager.class).notify(1, notification());
            }
        });
    }

    private void update(String message) {
        status = message;
        if (onChange != null) onChange.run();
    }

    private void requestStop() {
        if (child == null) {
            finishRun("Server stopped");
            return;
        }
        stopping = true;
        url = null;
        setupCode = null;
        update("Stopping Weaver…");
        child.destroy();
    }

    @Override public void onTimeout(int startId, int foregroundServiceType) {
        requestStop();
        stopForeground(STOP_FOREGROUND_REMOVE);
        stopSelf(startId);
    }

    private void finishRun(String message) {
        generation++;
        child = null;
        active = false;
        stopping = false;
        url = null;
        setupCode = null;
        update(message);
        stopForeground(STOP_FOREGROUND_REMOVE);
        stopSelf();
    }

    @Override public void onDestroy() {
        generation++;
        if (active) requestStop();
        super.onDestroy();
    }
}
