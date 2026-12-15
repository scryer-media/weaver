// SPDX-License-Identifier: GPL-3.0-or-later
package media.scryer.weaver;

import android.app.Activity;
import android.app.AlertDialog;
import android.content.ActivityNotFoundException;
import android.content.Intent;
import android.content.pm.PackageManager;
import android.net.Uri;
import android.os.Build;
import android.os.Bundle;
import android.os.Environment;
import android.os.storage.StorageManager;
import android.os.storage.StorageVolume;
import android.provider.DocumentsContract;
import android.text.format.Formatter;
import android.view.View;
import android.view.ViewGroup;
import android.view.WindowManager;
import android.widget.Button;
import android.widget.ProgressBar;
import android.widget.TextView;
import android.widget.Toast;

import java.io.File;

public final class Launcher extends Activity {
    private static final int PICK_DOWNLOAD = 1;
    private AlertDialog codeDialog;
    private Uri downloads;
    private int storageRequest;

    @Override public void onCreate(Bundle saved) {
        super.onCreate(saved);
        setContentView(R.layout.launcher);
        findViewById(R.id.mark).setClipToOutline(true);
        View viewport = findViewById(R.id.viewport);
        View content = findViewById(R.id.content);
        int maxWidth = Math.round(560 * getResources().getDisplayMetrics().density);
        viewport.addOnLayoutChangeListener((v, left, top, right, bottom, ol, ot, or, ob) -> {
            int width = Math.min(maxWidth, right - left - v.getPaddingLeft() - v.getPaddingRight());
            ViewGroup.LayoutParams params = content.getLayoutParams();
            if (width > 0 && params.width != width) {
                params.width = width;
                content.setLayoutParams(params);
            }
        });

        findViewById(R.id.primary).setOnClickListener(v -> {
            if (Server.url != null) {
                open(new Intent(Intent.ACTION_VIEW, Uri.parse(Server.url))
                    .addFlags(Intent.FLAG_ACTIVITY_NEW_TASK), "Install a browser to open Weaver.");
            } else if (!Server.active) {
                startForegroundService(new Intent(this, Server.class));
                requestNotifications();
            }
        });
        findViewById(R.id.stop).setOnClickListener(v ->
            startService(new Intent(this, Server.class).setAction(Server.STOP)));
        findViewById(R.id.reveal).setOnClickListener(v -> showCode());
        findViewById(R.id.browse).setOnClickListener(v -> browse());
    }

    private void requestNotifications() {
        String permission = android.Manifest.permission.POST_NOTIFICATIONS;
        if (Build.VERSION.SDK_INT >= 33 && checkSelfPermission(permission) != PackageManager.PERMISSION_GRANTED
                && !getPreferences(MODE_PRIVATE).getBoolean("askedForNotifications", false)) {
            getPreferences(MODE_PRIVATE).edit().putBoolean("askedForNotifications", true).apply();
            requestPermissions(new String[] {permission}, 2);
        }
    }

    @Override protected void onStart() {
        super.onStart();
        Server.onChange = this::render;
        render();
    }

    @Override protected void onResume() {
        super.onResume();
        int request = ++storageRequest;
        new Thread(() -> readStorage(request), "weaver-device-storage").start();
    }

    @Override protected void onStop() {
        ++storageRequest;
        Server.onChange = null;
        if (codeDialog != null) codeDialog.dismiss();
        super.onStop();
    }

    private void render() {
        boolean ready = Server.url != null;
        String state = ready ? "Running" : Server.stopping ? "Stopping…" : Server.active ? "Starting…" : "Stopped";
        String detail;
        if (ready) detail = "Open Weaver to manage your queue and downloads.";
        else if (Server.stopping) detail = "Closing the local server.";
        else if (Server.active) detail = "Preparing your local server.";
        else if ("Server stopped".equals(Server.status)) detail = "Start Weaver to manage downloads on this device.";
        else detail = Server.status;

        TextView headline = findViewById(R.id.state);
        headline.setText(state);
        headline.setTextColor(ready ? 0xffa1e6c7 : 0xfff6f0fb);
        ((TextView) findViewById(R.id.detail)).setText(detail);
        Button primary = findViewById(R.id.primary);
        primary.setText(ready ? "Open Weaver" : "Start server");
        primary.setVisibility(ready || !Server.active ? View.VISIBLE : View.GONE);
        findViewById(R.id.stop).setVisibility(Server.active && !Server.stopping ? View.VISIBLE : View.GONE);
        findViewById(R.id.setup).setVisibility(Server.setupCode != null ? View.VISIBLE : View.GONE);
        if (Server.setupCode == null && codeDialog != null) codeDialog.dismiss();
    }

    private void showCode() {
        if (Server.setupCode == null) return;
        codeDialog = new AlertDialog.Builder(this)
            .setTitle("Setup code").setMessage(Server.setupCode)
            .setPositiveButton("Done", null).create();
        codeDialog.getWindow().addFlags(WindowManager.LayoutParams.FLAG_SECURE);
        codeDialog.setOnDismissListener(dialog -> codeDialog = null);
        codeDialog.show();
    }

    private void readStorage(int request) {
        File[] media = getExternalMediaDirs();
        File root = media.length > 0 && media[0] != null ? media[0] : getFilesDir();
        long total = root.getTotalSpace();
        long free = root.getUsableSpace();
        Uri initial = null;
        if (media.length > 0 && media[0] != null
                && Environment.MEDIA_MOUNTED.equals(Environment.getExternalStorageState(root))) {
            StorageVolume volume = getSystemService(StorageManager.class).getStorageVolume(root);
            File folder = new File(root, "complete");
            if (volume != null && (folder.isDirectory() || folder.mkdirs())) {
                String id = volume.isPrimary() ? "primary" : volume.getUuid();
                if (id != null) initial = DocumentsContract.buildDocumentUri("com.android.externalstorage.documents",
                    id + ":Android/media/" + getPackageName() + "/complete");
            }
        }
        Uri directory = initial;
        runOnUiThread(() -> {
            if (request != storageRequest || isFinishing() || isDestroyed()) return;
            downloads = directory;
            String capacity = total > 0 ? Formatter.formatFileSize(this, free) + " free of "
                + Formatter.formatFileSize(this, total) : "Storage unavailable";
            ((TextView) findViewById(R.id.capacity)).setText(capacity);
            ProgressBar usage = findViewById(R.id.usage);
            usage.setVisibility(total > 0 ? View.VISIBLE : View.GONE);
            if (total > 0) usage.setProgress((int) Math.round(100.0 * (total - free) / total));
            findViewById(R.id.browse).setEnabled(downloads != null);
        });
    }

    private void browse() {
        if (downloads == null) return;
        Intent picker = new Intent(Intent.ACTION_OPEN_DOCUMENT).addCategory(Intent.CATEGORY_OPENABLE)
            .setType("*/*").putExtra(DocumentsContract.EXTRA_INITIAL_URI, downloads);
        try {
            startActivityForResult(picker, PICK_DOWNLOAD);
        } catch (ActivityNotFoundException error) {
            Toast.makeText(this, "No document picker is available.", Toast.LENGTH_LONG).show();
        }
    }

    @Override protected void onActivityResult(int request, int result, Intent data) {
        super.onActivityResult(request, result, data);
        if (request != PICK_DOWNLOAD || result != RESULT_OK || data == null || data.getData() == null) return;
        Uri file = data.getData();
        if (!"content".equals(file.getScheme())) return;
        open(new Intent(Intent.ACTION_VIEW).setDataAndType(file, getContentResolver().getType(file))
            .addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION), "No app can open this type of file.");
    }

    private void open(Intent intent, String fallback) {
        try {
            startActivity(intent);
        } catch (ActivityNotFoundException error) {
            Toast.makeText(this, fallback, Toast.LENGTH_LONG).show();
        }
    }
}
