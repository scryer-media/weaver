// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.ui

import android.content.Intent
import android.content.pm.PackageManager
import android.content.res.Configuration
import android.net.Uri
import android.os.Bundle
import android.view.Gravity
import android.view.ViewGroup
import android.webkit.ValueCallback
import android.webkit.WebChromeClient
import android.widget.FrameLayout
import android.widget.ProgressBar
import androidx.activity.ComponentActivity
import androidx.activity.enableEdgeToEdge
import androidx.core.view.ViewCompat
import androidx.core.view.WindowCompat
import androidx.core.view.WindowInsetsCompat
import java.security.MessageDigest
import media.scryer.weaver.BuildConfig
import media.scryer.weaver.WeaverApplication
import media.scryer.weaver.core.LinkCaller
import media.scryer.weaver.core.LinkContract
import media.scryer.weaver.core.LinkRequest
import media.scryer.weaver.core.LinkResult
import media.scryer.weaver.core.Palette
import media.scryer.weaver.core.WebMessage
import media.scryer.weaver.server.Phase
import media.scryer.weaver.server.ServerModel
import media.scryer.weaver.server.ServerStart
import media.scryer.weaver.server.ServerState
import media.scryer.weaver.server.WeaverService

/**
 * Links another app with the server on this device. Without a query it starts
 * the server and answers with its origin; with one it shows the server's own
 * consent page and answers with the address that page leads back to.
 */
class LinkActivity : ComponentActivity(), WebScreen.Events {
    private lateinit var app: WeaverApplication
    private val model: ServerModel get() = app.model
    private var request: LinkRequest? = null
    private var web: WebScreen? = null
    private var waiting: ProgressBar? = null
    private lateinit var root: FrameLayout
    private val start = ServerStart()
    private var shown = false
    private var rendererLost = false
    private val stateListener = ServerModel.Listener(::follow)

    override fun onCreate(savedInstanceState: Bundle?) {
        enableEdgeToEdge()
        super.onCreate(savedInstanceState)
        app = WeaverApplication.of(this)
        if (!callerRecognised()) return finishWith(LinkResult.CallerNotRecognised)
        if (intent.action != LinkContract.ACTION) return finishWith(LinkResult.Cancelled)
        if (intent.hasExtra(LinkContract.EXTRA_AUTHORIZE_QUERY)) {
            request = intent.getStringExtra(LinkContract.EXTRA_AUTHORIZE_QUERY)?.let(LinkRequest::parse)
                ?: return finishWith(LinkResult.Cancelled)
        }
        build()
        // A stop still finishing is followed by the start asked for here.
        val down = !model.state.running || model.state.phase == Phase.STOPPING
        if (down && !startServer()) return finishWith(LinkResult.ServerNotStarted)
        model.observe(stateListener)
    }

    override fun onResume() {
        super.onResume()
        web?.onResume()
    }

    override fun onPause() {
        web?.onPause()
        super.onPause()
    }

    override fun onDestroy() {
        model.forget(stateListener)
        web?.destroy()
        super.onDestroy()
    }

    /** Whoever is asking, by package and signing certificate. */
    private fun callerRecognised(): Boolean {
        val name = callingPackage ?: return false
        val signers = try {
            packageManager.getPackageInfo(name, PackageManager.GET_SIGNING_CERTIFICATES)
                .signingInfo?.apkContentsSigners.orEmpty()
        } catch (_: PackageManager.NameNotFoundException) {
            return false
        }
        val digests = signers.map { signer ->
            MessageDigest.getInstance("SHA-256").digest(signer.toByteArray()).joinToString("") { "%02x".format(it) }
        }
        return LinkCaller.isRecognised(name, digests, LinkCaller.expected(BuildConfig.LINK_CALLER_DIGESTS))
    }

    /** The same start the person's own Start makes. */
    private fun startServer(): Boolean = try {
        app.settings.firstRunDone = true
        WeaverService.start(this)
        true
    } catch (_: IllegalStateException) {
        // Android refuses a foreground service started from the background.
        false
    }

    private fun follow(state: ServerState) {
        if (isFinishing) return
        if (shown) {
            // The page cannot answer without its server.
            if (!state.ready) finishWith(LinkResult.Cancelled)
            return
        }
        when (start.on(state)) {
            ServerStart.Outcome.WAITING -> Unit
            ServerStart.Outcome.NOT_STARTED -> finishWith(LinkResult.ServerNotStarted)
            ServerStart.Outcome.READY -> {
                val origin = state.origin ?: return
                val asked = request
                if (asked == null) finishWith(LinkResult.ServerReady(origin)) else show(origin, asked)
            }
        }
    }

    private fun show(origin: String, asked: LinkRequest) {
        val screen = WebScreen(this, root, app.isTv, app.settings, this) { url -> takeAnswer(url, asked) }
        if (!screen.create()) return finishWith(LinkResult.Cancelled)
        waiting?.let(root::removeView)
        web = screen
        shown = true
        screen.load(origin, asked.path)
        screen.webView?.requestFocus()
    }

    private fun takeAnswer(url: String, asked: LinkRequest): Boolean {
        if (!asked.isAnswer(url)) return false
        finishWith(LinkResult.Answered(url))
        return true
    }

    private fun finishWith(result: LinkResult) {
        if (isFinishing) return
        val data = when (result) {
            is LinkResult.ServerReady -> Intent().putExtra(LinkContract.EXTRA_ORIGIN, result.origin)
            is LinkResult.Answered -> Intent().putExtra(LinkContract.EXTRA_REDIRECT_URL, result.redirectUrl)
            LinkResult.Cancelled, LinkResult.CallerNotRecognised, LinkResult.ServerNotStarted -> null
        }
        setResult(result.code, data)
        finish()
    }

    private fun build() {
        val night = resources.configuration.uiMode and Configuration.UI_MODE_NIGHT_MASK == Configuration.UI_MODE_NIGHT_YES
        val palette = model.palette(night) ?: app.settings.palette(night) ?: Palette.default(night)
        root = FrameLayout(this)
        root.setBackgroundColor(palette.app)
        val spinner = ProgressBar(this)
        waiting = spinner
        val wrap = ViewGroup.LayoutParams.WRAP_CONTENT
        root.addView(spinner, FrameLayout.LayoutParams(wrap, wrap, Gravity.CENTER))
        setContentView(root)
        WindowCompat.getInsetsController(window, root).apply {
            isAppearanceLightStatusBars = !palette.dark
            isAppearanceLightNavigationBars = !palette.dark
        }
        ViewCompat.setOnApplyWindowInsetsListener(root) { view, insets ->
            val bars = insets.getInsets(
                WindowInsetsCompat.Type.systemBars() or WindowInsetsCompat.Type.displayCutout() or WindowInsetsCompat.Type.ime(),
            )
            view.setPadding(bars.left, bars.top, bars.right, bars.bottom)
            WindowInsetsCompat.CONSUMED
        }
    }

    // The consent page needs nothing else from the app, and nothing leaves it.

    override fun onMessage(message: WebMessage) = Unit

    override fun onHello() = Unit

    override fun onExternalLink(uri: String) = Unit

    override fun onDownload(url: String, cookie: String?, userAgent: String, contentDisposition: String?, mimeType: String?) = Unit

    override fun onFileChooser(callback: ValueCallback<Array<Uri>>, params: WebChromeClient.FileChooserParams): Boolean = false

    /** Loads the page once more; a second loss ends the request. */
    override fun onRendererGone(crashed: Boolean) {
        val origin = model.state.origin
        val asked = request
        if (rendererLost || origin == null || asked == null) return finishWith(LinkResult.Cancelled)
        rendererLost = true
        show(origin, asked)
    }

    override fun onMainFrameError() = Unit
}
