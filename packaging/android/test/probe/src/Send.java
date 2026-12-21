// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
package media.scryer.weaver.netprobe;

import android.app.Activity;
import android.content.ClipData;
import android.content.Intent;
import android.net.Uri;
import android.os.Bundle;
import android.util.Log;

/**
 * Hands a file in files/share to another app with a read grant, as a real sender does.
 * Extras: name, mime, action (VIEW or SEND), target (package, optional).
 * Logs "WeaverSend started <action> <uri>" or "WeaverSend failed <reason>".
 */
public final class Send extends Activity {
    @Override protected void onCreate(Bundle state) {
        super.onCreate(state);
        Intent in = getIntent();
        String name = in.getStringExtra("name");
        String mime = in.getStringExtra("mime");
        String action = "SEND".equals(in.getStringExtra("action")) ? Intent.ACTION_SEND : Intent.ACTION_VIEW;
        Uri uri = new Uri.Builder().scheme("content").authority("media.scryer.weaver.netprobe.files").appendPath(name).build();
        getSharedPreferences("mime", 0).edit().putString(name, mime).commit();
        Intent out = new Intent(action);
        if (Intent.ACTION_SEND.equals(action)) {
            out.setType(mime);
            out.putExtra(Intent.EXTRA_STREAM, uri);
            out.setClipData(ClipData.newRawUri(name, uri));
        } else {
            out.setDataAndType(uri, mime);
        }
        out.addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION);
        String target = in.getStringExtra("target");
        if (target != null) out.setPackage(target);
        try {
            startActivity(out);
            Log.i("WeaverSend", "started " + action + " " + uri);
        } catch (RuntimeException e) {
            Log.i("WeaverSend", "failed " + e);
        }
        finish();
    }
}
