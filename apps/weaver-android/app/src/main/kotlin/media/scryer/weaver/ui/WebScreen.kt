// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.ui

import android.annotation.SuppressLint
import android.content.Context
import android.graphics.Bitmap
import android.net.Uri
import android.os.Bundle
import android.view.ViewGroup
import android.webkit.CookieManager
import android.webkit.PermissionRequest
import android.webkit.RenderProcessGoneDetail
import android.webkit.ValueCallback
import android.webkit.WebChromeClient
import android.webkit.WebResourceRequest
import android.webkit.WebResourceResponse
import android.webkit.WebSettings
import android.webkit.WebView
import android.webkit.WebViewClient
import android.widget.FrameLayout
import java.io.ByteArrayInputStream
import androidx.core.content.ContextCompat
import androidx.webkit.JavaScriptReplyProxy
import androidx.webkit.ProxyConfig
import androidx.webkit.ProxyController
import androidx.webkit.WebSettingsCompat
import androidx.webkit.WebViewCompat
import androidx.webkit.WebViewFeature
import media.scryer.weaver.core.Bridge
import media.scryer.weaver.core.LinkTarget
import media.scryer.weaver.core.OpenItem
import media.scryer.weaver.core.Origins
import media.scryer.weaver.core.WebMessage
import media.scryer.weaver.server.AppSettings

/**
 * The in-app web screen: one WebView showing the local server, the bridge to
 * it, and everything the WebView asks the app to do.
 */
class WebScreen(
    private val context: Context,
    private val host: FrameLayout,
    private val isTv: Boolean,
    private val settings: AppSettings,
    private val events: Events,
    /** Sees every main-frame navigation first; true keeps it from loading. */
    private val takeNavigation: (String) -> Boolean = { false },
) {
    interface Events {
        fun onMessage(message: WebMessage)
        fun onHello()
        fun onExternalLink(uri: String)
        fun onDownload(url: String, cookie: String?, userAgent: String, contentDisposition: String?, mimeType: String?)
        fun onFileChooser(callback: ValueCallback<Array<Uri>>, params: WebChromeClient.FileChooserParams): Boolean
        fun onRendererGone(crashed: Boolean)
        fun onMainFrameError()
    }

    var webView: WebView? = null
        private set
    private var origin: String? = null
    private var listenerOrigin: String? = null
    private var reply: JavaScriptReplyProxy? = null
    private var helloSeen = false

    /** The URL loaded last, so a renderer restart lands back on it. */
    private var lastUrl: String? = null

    /**
     * Back is one step through the page's history, whatever put it there: the
     * WebView's own Back passes over an entry the page added without a press,
     * and what is open on screen has one.
     */
    val canGoBack: Boolean get() = webView?.copyBackForwardList()?.let { it.currentIndex > 0 } == true

    /** Creates the WebView. False when Android has no usable WebView. */
    fun create(): Boolean {
        if (webView != null) return true
        if (WebViewCompat.getCurrentWebViewPackage(context) == null) return false
        val view = try {
            WebView(context)
        } catch (_: RuntimeException) {
            // MissingWebViewPackageException and friends arrive as runtime exceptions.
            return false
        }
        configure(view)
        dropPagesOfEarlierInstall(view)
        host.addView(view, FrameLayout.LayoutParams(ViewGroup.LayoutParams.MATCH_PARENT, ViewGroup.LayoutParams.MATCH_PARENT))
        webView = view
        listenerOrigin = null
        return true
    }

    /**
     * Going back shows the page the WebView kept without asking the server for
     * it, and what it kept outlives an update of the app.
     */
    private fun dropPagesOfEarlierInstall(view: WebView) {
        val install = context.packageManager.getPackageInfo(context.packageName, 0).lastUpdateTime
        if (settings.pagesOfInstall == install) return
        view.clearCache(true)
        settings.pagesOfInstall = install
    }

    @SuppressLint("SetJavaScriptEnabled")
    private fun configure(view: WebView) {
        view.isFocusable = true
        view.isFocusableInTouchMode = true
        with(view.settings) {
            javaScriptEnabled = true
            domStorageEnabled = true
            allowFileAccess = false
            allowContentAccess = false
            mixedContentMode = WebSettings.MIXED_CONTENT_NEVER_ALLOW
            setSupportMultipleWindows(false)
            javaScriptCanOpenWindowsAutomatically = false
            setGeolocationEnabled(false)
            if (isTv) {
                // The page names the width it is laid out at in its viewport
                // tag, and is drawn at the scale that fits it to the screen.
                useWideViewPort = true
                loadWithOverviewMode = true
                // Focus stays on what the page gave it to as this view takes it back.
                setNeedInitialFocus(false)
            }
            userAgentString = userAgentString + " WeaverAndroid/1 (" + (if (isTv) "tv" else "phone") + ")"
        }
        if (WebViewFeature.isFeatureSupported(WebViewFeature.ALGORITHMIC_DARKENING)) {
            WebSettingsCompat.setAlgorithmicDarkeningAllowed(view.settings, false)
        }
        CookieManager.getInstance().setAcceptThirdPartyCookies(view, false)
        view.webViewClient = Client()
        view.webChromeClient = Chrome()
        view.setDownloadListener { url, userAgent, contentDisposition, mimeType, _ ->
            val local = origin
            if (local != null && Origins.isSameOrigin(url, local)) {
                events.onDownload(url, CookieManager.getInstance().getCookie(url), userAgent, contentDisposition, mimeType)
            }
        }
    }

    /**
     * Shows the server at `origin`, at `path` (which may carry a fragment). With `history`, the
     * pages before it are there to go back to as well.
     */
    fun load(origin: String, path: String = "/", history: Bundle? = null) {
        val view = webView ?: return
        if (this.origin != origin) {
            this.origin = origin
            bindBridge(view, origin)
        }
        lastUrl = origin + path
        DeviceCookie.prepare {
            LocalOnly.apply(context) {
                // A later load, or the end of this WebView, may have come first.
                if (webView !== view) return@apply
                if (history == null || view.restoreState(history) == null) lastUrl?.let(view::loadUrl)
            }
        }
    }

    /** True once a page of this origin has been loaded. */
    fun isShowing(origin: String): Boolean = this.origin == origin && lastUrl != null

    private fun bindBridge(view: WebView, origin: String) {
        if (!WebViewFeature.isFeatureSupported(WebViewFeature.WEB_MESSAGE_LISTENER)) return
        if (listenerOrigin != null) WebViewCompat.removeWebMessageListener(view, Bridge.OBJECT_NAME)
        WebViewCompat.addWebMessageListener(view, Bridge.OBJECT_NAME, setOf(origin)) { _, message, sourceOrigin, isMainFrame, replyProxy ->
            if (!isMainFrame || sourceOrigin.toString().trimEnd('/') != this.origin) return@addWebMessageListener
            val parsed = Bridge.parse(message.data) ?: return@addWebMessageListener
            if (parsed == WebMessage.Hello) {
                reply = replyProxy
                helloSeen = true
                events.onHello()
            } else {
                events.onMessage(parsed)
            }
        }
        listenerOrigin = origin
    }

    /** Hands items to the web's Add dialog. False until the page has said hello. */
    fun open(items: List<OpenItem>): Boolean {
        val proxy = reply ?: return false
        if (!WebViewFeature.isFeatureSupported(WebViewFeature.WEB_MESSAGE_LISTENER)) return false
        if (!helloSeen || items.isEmpty()) return false
        for (message in Bridge.openMessages(items)) proxy.postMessage(message)
        return true
    }

    /** Posts a message to the page that is shown, if it has said hello. */
    fun post(message: String) {
        val proxy = reply ?: return
        if (WebViewFeature.isFeatureSupported(WebViewFeature.WEB_MESSAGE_LISTENER)) proxy.postMessage(message)
    }

    val ready: Boolean get() = helloSeen && reply != null

    fun goBack() {
        webView?.evaluateJavascript("history.back()", null)
    }

    fun onResume() {
        webView?.onResume()
    }

    fun onPause() {
        webView?.onPause()
        CookieManager.getInstance().flush()
    }

    fun destroy() {
        webView?.let { view ->
            host.removeView(view)
            view.destroy()
        }
        webView = null
        reply = null
        helloSeen = false
        origin = null
        lastUrl = null
        listenerOrigin = null
    }

    /** The page that is shown and the ones before it, to load it with after a [release]. */
    fun history(): Bundle? = Bundle().takeIf { webView?.saveState(it) != null }

    /** Ends the WebView and its renderer to give their memory back. Answers the page to restore. */
    fun release(): String? {
        val url = currentUrl()
        destroy()
        return url
    }

    /** The page that is shown, or the one loaded last when the WebView names none of the server's. */
    private fun currentUrl(): String? = webView?.url?.takeIf { Origins.isSameOrigin(it, origin) } ?: lastUrl

    private fun resetBridge() {
        reply = null
        helloSeen = false
    }

    private inner class Client : WebViewClient() {
        override fun shouldOverrideUrlLoading(view: WebView, request: WebResourceRequest): Boolean {
            val url = request.url.toString()
            if (request.isForMainFrame && takeNavigation(url)) return true
            return when (val target = Origins.classify(url, origin)) {
                LinkTarget.Local -> false
                is LinkTarget.External -> {
                    if (request.isForMainFrame && (request.hasGesture() || isTv)) events.onExternalLink(target.uri)
                    true
                }
                LinkTarget.Refused -> true
            }
        }

        /**
         * Cleartext goes to the local server only. The network security config
         * can only narrow it to IPv4 literals; this narrows it to the origin.
         */
        override fun shouldInterceptRequest(view: WebView, request: WebResourceRequest): WebResourceResponse? {
            if (request.url.scheme?.lowercase() != "http") return null
            if (Origins.isSameOrigin(request.url.toString(), origin)) return null
            return WebResourceResponse("text/plain", "utf-8", 403, "Forbidden", emptyMap(), ByteArrayInputStream(ByteArray(0)))
        }

        override fun onPageStarted(view: WebView, url: String?, favicon: Bitmap?) {
            resetBridge()
            // Signing in reloads the page: the session is kept from here on,
            // even if the app is ended before Android would have saved it.
            CookieManager.getInstance().flush()
        }

        override fun onReceivedError(view: WebView, request: WebResourceRequest, error: android.webkit.WebResourceError) {
            if (request.isForMainFrame) events.onMainFrameError()
        }

        override fun onRenderProcessGone(view: WebView, detail: RenderProcessGoneDetail): Boolean {
            lastUrl = release()
            events.onRendererGone(detail.didCrash())
            return true
        }
    }

    private inner class Chrome : WebChromeClient() {
        override fun onShowFileChooser(
            webView: WebView,
            filePathCallback: ValueCallback<Array<Uri>>,
            fileChooserParams: FileChooserParams,
        ): Boolean = events.onFileChooser(filePathCallback, fileChooserParams)

        override fun onPermissionRequest(request: PermissionRequest) {
            request.deny()
        }
    }

    /** The page to restore after a renderer restart. */
    fun takeRestoreUrl(): String? = lastUrl
}

/**
 * Keeps the WebView's network to this device. The component makes requests of
 * its own, for form filling for example, which no page asks for and no page
 * setting stops. Everything but the local server goes to a proxy that is not
 * there, so it fails before a name is looked up.
 */
private object LocalOnly {
    private const val NO_PROXY = "http://127.0.0.1:9"
    private var applied = false

    /** Runs `then` on the main thread once the restriction is in force. */
    fun apply(context: Context, then: () -> Unit) {
        if (!applied && WebViewFeature.isFeatureSupported(WebViewFeature.PROXY_OVERRIDE)) {
            val config = ProxyConfig.Builder()
                .addProxyRule(NO_PROXY)
                .addBypassRule(Origins.HOST)
                .build()
            ProxyController.getInstance().setProxyOverride(config, ContextCompat.getMainExecutor(context)) {
                applied = true
                then()
            }
        } else {
            then()
        }
    }
}
