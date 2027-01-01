// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

package media.scryer.weaver.ui

import android.Manifest
import android.app.Dialog
import android.content.ActivityNotFoundException
import android.content.ClipData
import android.content.Intent
import android.content.pm.PackageManager
import android.content.res.Configuration
import android.net.ConnectivityManager
import android.net.NetworkCapabilities
import android.net.Uri
import android.os.Build
import android.os.Bundle
import android.os.Handler
import android.os.Looper
import android.os.PowerManager
import android.provider.Settings
import android.view.View
import android.view.ViewGroup
import android.view.WindowManager
import android.webkit.ValueCallback
import android.webkit.WebChromeClient
import android.widget.FrameLayout
import android.widget.ScrollView
import android.widget.Toast
import androidx.activity.ComponentActivity
import androidx.activity.OnBackPressedCallback
import androidx.activity.enableEdgeToEdge
import androidx.activity.result.contract.ActivityResultContracts
import androidx.core.app.NotificationManagerCompat
import androidx.core.net.toUri
import androidx.core.view.ViewCompat
import androidx.core.view.WindowCompat
import androidx.core.view.WindowInsetsCompat
import androidx.webkit.WebViewCompat
import java.util.concurrent.Executors
import media.scryer.weaver.R
import media.scryer.weaver.WeaverApplication
import media.scryer.weaver.core.Bridge
import media.scryer.weaver.core.FilePickers
import media.scryer.weaver.core.HiddenRelease
import media.scryer.weaver.core.InboundReads
import media.scryer.weaver.core.KeyboardInset
import media.scryer.weaver.core.NetworkCarriers
import media.scryer.weaver.core.Origins
import media.scryer.weaver.core.Palette
import media.scryer.weaver.core.SaveProgress
import media.scryer.weaver.core.WebComponent
import media.scryer.weaver.core.WebMessage
import media.scryer.weaver.core.WifiOnlyChoice
import media.scryer.weaver.server.LanAddresses
import media.scryer.weaver.server.Phase
import media.scryer.weaver.server.ServerModel
import media.scryer.weaver.server.ServerState
import media.scryer.weaver.server.Storage
import media.scryer.weaver.server.StorageOption
import media.scryer.weaver.server.WeaverService

/**
 * The launcher activity. It shows the web UI while the server is up, and the
 * native first-run or Device screen when it is not or when asked for.
 */
class MainActivity : ComponentActivity(), DeviceActions, WebScreen.Events {
    private enum class Screen { NONE, FIRST_RUN, DEVICE, WEB }

    private lateinit var app: WeaverApplication
    private val model: ServerModel get() = app.model
    private lateinit var root: FrameLayout
    private lateinit var webHost: FrameLayout
    private lateinit var nativeHost: FrameLayout
    private lateinit var web: WebScreen
    private val main = Handler(Looper.getMainLooper())
    private val pageSave by lazy { Downloads.PageSave(applicationContext) }
    private val background = Executors.newSingleThreadExecutor { Thread(it, "weaver-ui-io").apply { isDaemon = true } }

    private var screen = Screen.NONE
    private var deviceRequested = false
    private var webMissing = false
    private val webViewVersion: String? get() = WebViewCompat.getCurrentWebViewPackage(this)?.versionName
    private val webUnusable: Boolean get() = webMissing || WebComponent.isOutdated(webViewVersion)

    /** Set when the page's renderer crashed too often; "Open Weaver" clears it to retry. */
    private var rendererGaveUp = false
    private var loadedOrigin: String? = null
    private var loadedCode: String? = null
    private var rendererLosses = 0
    private var storage: List<StorageOption>? = null
    private var factsRequest = 0
    private var fileCallback: ValueCallback<Array<Uri>>? = null
    private var panel: Dialog? = null

    private val saveProgress = SaveProgress()

    /** The page that was shown when the web view was released, to come back to. */
    private var releasedUrl: String? = null

    /** The pages before it, and it, as the web view had them. */
    private var releasedHistory: Bundle? = null
    private val webRelease = HiddenRelease(
        delayMs = WEB_RELEASE_DELAY_MS,
        scheduler = { delayMs, task ->
            val posted = Runnable { task() }
            main.postDelayed(posted, delayMs)
            val cancel = { main.removeCallbacks(posted) }
            cancel
        },
        busy = { fileCallback != null || saveProgress.state == SaveProgress.State.SAVING },
        release = { releaseWeb() },
    )

    private val stateListener = ServerModel.Listener { render() }
    private val paletteListener: (Palette) -> Unit = { render() }

    private val fileChooser = registerForActivityResult(ActivityResultContracts.StartActivityForResult()) { result ->
        fileCallback?.onReceiveValue(WebChromeClient.FileChooserParams.parseResult(result.resultCode, result.data))
        fileCallback = null
    }

    private val notificationPermission = registerForActivityResult(ActivityResultContracts.RequestPermission()) {
        loadFacts()
    }

    private val back = object : OnBackPressedCallback(true) {
        override fun handleOnBackPressed() {
            when {
                screen == Screen.DEVICE && deviceRequested && model.state.ready && !webUnusable && !rendererGaveUp -> {
                    deviceRequested = false
                    render()
                }
                screen == Screen.WEB && web.canGoBack -> web.goBack()
                else -> {
                    isEnabled = false
                    onBackPressedDispatcher.onBackPressed()
                    isEnabled = true
                }
            }
        }
    }

    override fun onCreate(savedInstanceState: Bundle?) {
        enableEdgeToEdge()
        super.onCreate(savedInstanceState)
        app = WeaverApplication.of(this)
        root = FrameLayout(this)
        webHost = FrameLayout(this)
        nativeHost = FrameLayout(this)
        root.addView(webHost, FrameLayout.LayoutParams(ViewGroup.LayoutParams.MATCH_PARENT, ViewGroup.LayoutParams.MATCH_PARENT))
        root.addView(nativeHost, FrameLayout.LayoutParams(ViewGroup.LayoutParams.MATCH_PARENT, ViewGroup.LayoutParams.MATCH_PARENT))
        setContentView(root)
        applyInsets()
        web = WebScreen(this, webHost, app.isTv, app.settings, this)
        onBackPressedDispatcher.addCallback(this, back)
        for (night in listOf(false, true)) {
            if (model.palette(night) == null) app.settings.palette(night)?.let { model.setPalette(night, it) }
        }
        if (savedInstanceState == null || !savedInstanceState.getBoolean(STATE_HANDLED)) handleIntent(intent)
    }

    override fun onSaveInstanceState(outState: Bundle) {
        super.onSaveInstanceState(outState)
        outState.putBoolean(STATE_HANDLED, true)
    }

    override fun onNewIntent(intent: Intent) {
        super.onNewIntent(intent)
        handleIntent(intent)
    }

    override fun onStart() {
        super.onStart()
        webRelease.shown()
        model.observePalette(paletteListener)
        model.observe(stateListener)
        loadFacts()
    }

    override fun onResume() {
        super.onResume()
        web.onResume()
    }

    override fun onPause() {
        web.onPause()
        super.onPause()
    }

    override fun onStop() {
        model.forget(stateListener)
        model.forgetPalette(paletteListener)
        factsRequest++
        webRelease.hidden()
        super.onStop()
    }

    override fun onTrimMemory(level: Int) {
        super.onTrimMemory(level)
        webRelease.trim(level)
    }

    override fun onDestroy() {
        webRelease.shown()
        panel?.dismiss()
        fileCallback?.onReceiveValue(null)
        web.destroy()
        background.execute { pageSave.discard() }
        background.shutdown()
        super.onDestroy()
    }

    override fun onConfigurationChanged(newConfig: Configuration) {
        super.onConfigurationChanged(newConfig)
        web.webView?.settings?.textZoom = (newConfig.fontScale * 100).toInt()
        // The palette is kept per system night mode, so the bars and the
        // native screen repaint with the slot for the new one.
        paintBars()
        renderNative(force = true)
    }

    private fun applyInsets() {
        ViewCompat.setOnApplyWindowInsetsListener(root) { view, insets ->
            val bars = insets.getInsets(WindowInsetsCompat.Type.systemBars() or WindowInsetsCompat.Type.displayCutout())
            val ime = WindowInsetsCompat.Type.ime()
            val keyboard = KeyboardInset.bottom(app.isTv, insets.isVisible(ime), insets.getInsets(ime).bottom, view.height)
            view.setPadding(bars.left, bars.top, bars.right, maxOf(bars.bottom, keyboard))
            WindowInsetsCompat.CONSUMED
        }
    }

    private fun dp(value: Int): Int = (value * resources.displayMetrics.density + 0.5f).toInt()

    private val systemNight: Boolean
        get() = resources.configuration.uiMode and Configuration.UI_MODE_NIGHT_MASK == Configuration.UI_MODE_NIGHT_YES

    private val palette: Palette
        get() = model.palette(systemNight) ?: Palette.default(systemNight)

    private fun kit(): Kit = Kit(this, palette, wide = resources.configuration.screenWidthDp >= 640, tv = app.isTv)

    // ---------------------------------------------------------------- render

    private fun render() {
        val state = model.state
        setSecure(state.setupCode != null)
        val target = when {
            state.ready && !webUnusable && !rendererGaveUp && !deviceRequested -> Screen.WEB
            !app.settings.firstRunDone && !state.running -> Screen.FIRST_RUN
            else -> Screen.DEVICE
        }
        val before = web.webView
        if (target == Screen.WEB) showWeb(state) else loadedIfStale(state)
        val changed = target != screen
        screen = if (target == Screen.WEB && (webUnusable || rendererGaveUp)) Screen.DEVICE else target
        webHost.visibility = if (screen == Screen.WEB) View.VISIBLE else View.INVISIBLE
        nativeHost.visibility = if (screen == Screen.WEB) View.GONE else View.VISIBLE
        paintBars()
        renderNative(force = changed)
        if ((changed || web.webView !== before) && screen == Screen.WEB) web.webView?.requestFocus()
        flushPending()
    }

    /** Forgets the loaded page once the server is down, so its next start loads afresh. */
    private fun loadedIfStale(state: ServerState) {
        if (!state.ready) {
            loadedOrigin = null
            loadedCode = null
            releasedUrl = null
            releasedHistory = null
        }
    }

    /** Lets the page and its renderer go while nobody sees them. The server is not touched. */
    private fun releaseWeb() {
        if (web.webView == null) return
        releasedHistory = web.history()
        releasedUrl = web.release()
        loadedOrigin = null
    }

    private fun showWeb(state: ServerState) {
        val origin = state.origin ?: return
        // A release stands until the window is back, which renders again.
        if (webRelease.released) return
        if (web.webView == null && !web.create()) {
            webMissing = true
            return
        }
        val code = state.setupCode
        if (loadedOrigin != origin || (code != null && code != loadedCode)) {
            loadedOrigin = origin
            loadedCode = code
            val restore = releasedUrl?.takeIf { Origins.isSameOrigin(it, origin) }
            releasedUrl = null
            val history = releasedHistory?.takeIf { restore != null && code == null }
            releasedHistory = null
            val path = when {
                code != null -> "/#setup-code=" + Uri.encode(code)
                else -> restore?.removePrefix(origin)?.ifEmpty { null } ?: "/"
            }
            web.load(origin, path, history)
        }
    }

    private fun paintBars() {
        val p = palette
        root.setBackgroundColor(if (screen == Screen.WEB) p.chrome else p.app)
        WindowCompat.getInsetsController(window, root).apply {
            isAppearanceLightStatusBars = !p.dark
            isAppearanceLightNavigationBars = !p.dark
        }
    }

    private fun renderNative(force: Boolean) {
        if (screen == Screen.WEB || screen == Screen.NONE) {
            if (force) nativeHost.removeAllViews()
            return
        }
        val focus = focusedKey(nativeHost)
        val scroll = nativeHost.findViewWithTag<ScrollView>("scroll")?.scrollY ?: 0
        val kit = kit()
        val view = when (screen) {
            Screen.FIRST_RUN -> if (app.isTv) TvFirstRunScreen.build(
                kit,
                storage,
                storage?.let { Storage.roomiest(it, app.settings.storageRoot) },
                onPick = ::pickStorage,
                onStart = ::startOnTv,
            ) else FirstRunScreen.build(kit, storageLabel(), onStart = { start() }, onDevice = {
                app.settings.firstRunDone = true
                deviceRequested = true
                render()
            })
            else -> DeviceScreen.build(kit, model.state, facts(), this)
        }
        nativeHost.removeAllViews()
        nativeHost.addView(view, FrameLayout.LayoutParams(ViewGroup.LayoutParams.MATCH_PARENT, ViewGroup.LayoutParams.MATCH_PARENT))
        view.findViewWithTag<ScrollView>("scroll")?.let { s -> s.post { s.scrollTo(0, scroll) } }
        when {
            restoreFocus(view, focus) -> Unit
            force -> defaultFocus(view)
            // The button that was pressed went with the state it changed: a remote goes to the one in its place.
            app.isTv -> restoreFocus(view, "focus:open") || restoreFocus(view, "focus:start")
        }
    }

    private fun defaultFocus(view: View) {
        val preferred = listOf("focus:open", "focus:first-start", "focus:start", "focus:boot")
        for (key in preferred) if (restoreFocus(view, key)) return
    }

    private fun storageLabel(): String? {
        val options = storage ?: return null
        return (options.firstOrNull { it.root.path == app.settings.storageRoot } ?: options.firstOrNull())?.label
    }

    private fun facts(): DeviceFacts {
        val power = getSystemService(PowerManager::class.java)
        val batteryIntent = Intent(Settings.ACTION_IGNORE_BATTERY_OPTIMIZATION_SETTINGS)
        val notificationsBlocked = !NotificationManagerCompat.from(this).areNotificationsEnabled() ||
            (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU &&
                checkSelfPermission(Manifest.permission.POST_NOTIFICATIONS) != PackageManager.PERMISSION_GRANTED)
        return DeviceFacts(
            storage = storage,
            pickedStorage = app.settings.storageRoot,
            wifiOnly = app.settings.wifiOnly,
            offersWifiOnly = WifiOnlyChoice.offered(networkInUse()),
            startOnBoot = app.settings.startOnBoot,
            batteryUnrestricted = power.isIgnoringBatteryOptimizations(packageName),
            // A TV answers for the battery screen with one that closes at once.
            canChangeBattery = !app.isTv && batteryIntent.resolveActivity(packageManager) != null,
            notificationsBlocked = notificationsBlocked,
            webViewVersion = webViewVersion,
            webViewMissing = webMissing || WebViewCompat.getCurrentWebViewPackage(this) == null,
            webViewOutdated = WebComponent.isOutdated(webViewVersion),
            rendererFailed = rendererGaveUp,
            firstRunDone = app.settings.firstRunDone,
            foldersSeeded = app.settings.foldersSeeded,
        )
    }

    private fun networkInUse(): NetworkCarriers? {
        val connectivity = getSystemService(ConnectivityManager::class.java)
        val capabilities = connectivity.getNetworkCapabilities(connectivity.activeNetwork) ?: return null
        return NetworkCarriers(
            ethernet = capabilities.hasTransport(NetworkCapabilities.TRANSPORT_ETHERNET),
            wifi = capabilities.hasTransport(NetworkCapabilities.TRANSPORT_WIFI),
            cellular = capabilities.hasTransport(NetworkCapabilities.TRANSPORT_CELLULAR),
        )
    }

    private fun loadFacts() {
        val request = ++factsRequest
        background.execute {
            val options = Storage.options(this)
            main.post {
                if (request != factsRequest || isDestroyed) return@post
                storage = options
                renderNative(force = false)
            }
        }
    }

    private fun setSecure(secure: Boolean) {
        if (secure) window.addFlags(WindowManager.LayoutParams.FLAG_SECURE)
        else window.clearFlags(WindowManager.LayoutParams.FLAG_SECURE)
    }

    // --------------------------------------------------------------- intents

    private fun handleIntent(intent: Intent?) {
        if (intent == null) return
        if (intent.action == ACTION_SHOW_DEVICE) {
            deviceRequested = true
            render()
            return
        }
        if (intent.action !in INCOMING_ACTIONS) return
        val sources = Incoming.sources(intent, LogShare.authority(this))
        setIntent(Intent(Intent.ACTION_MAIN))
        if (sources.isEmpty()) {
            toast(R.string.incoming_unsupported)
            return
        }
        val admission = app.inboundReads.submit(asksSender = sources.any { it is Incoming.Source.Content }) {
            val outcome = Incoming.read(app, app.inboundReads.watch, sources)
            main.post {
                when (outcome.ending) {
                    Incoming.Ending.TOO_LARGE -> toast(R.string.incoming_too_large)
                    Incoming.Ending.SENDER_STOPPED -> toast(R.string.incoming_unreadable)
                    Incoming.Ending.ALL_READ -> when {
                        outcome.unreadable > 0 -> toast(R.string.incoming_unreadable)
                        outcome.refused > 0 -> toast(R.string.incoming_unsupported)
                    }
                }
                if (outcome.items.isEmpty()) return@post
                if (!model.queueOpen(outcome.items)) {
                    toast(R.string.incoming_full)
                    return@post
                }
                if (!model.state.running) start()
                flushPending()
            }
        }
        when (admission) {
            InboundReads.Admission.TAKEN -> Unit
            InboundReads.Admission.FULL -> toast(R.string.incoming_full)
            InboundReads.Admission.SENDERS_STUCK -> toast(R.string.incoming_unreadable)
        }
    }

    private fun flushPending() {
        if (!model.hasPending || screen != Screen.WEB || !web.ready) return
        val items = model.takePending()
        if (!web.open(items)) model.queueOpen(items)
    }

    // --------------------------------------------------------- device actions

    override fun start() {
        app.settings.firstRunDone = true
        deviceRequested = false
        askForNotificationsOnce()
        WeaverService.start(this)
        render()
    }

    /** Starts with the volume the TV's first screen shows as the one in use. */
    private fun startOnTv() {
        val known = storage
        if (known != null) {
            startWith(known)
            return
        }
        // Pressed before the volumes were read.
        background.execute {
            val options = Storage.options(this)
            main.post { if (!isDestroyed) startWith(options) }
        }
    }

    private fun startWith(options: List<StorageOption>) {
        Storage.roomiest(options, app.settings.storageRoot)?.let { app.settings.storageRoot = it.root.path }
        start()
    }

    override fun stop() {
        WeaverService.stop(this)
    }

    override fun openWeaver() {
        deviceRequested = false
        if (rendererGaveUp) {
            rendererGaveUp = false
            rendererLosses = 0
        }
        render()
    }

    override fun shareLog() {
        val secrets = listOfNotNull(model.state.setupCode, model.state.deviceToken?.value)
        background.execute {
            val uri = LogShare.prepare(this, secrets)
            main.post {
                if (uri == null) {
                    toast(R.string.log_none)
                    return@post
                }
                val send = Intent(Intent.ACTION_SEND)
                    .setType("text/plain")
                    .putExtra(Intent.EXTRA_STREAM, uri)
                    .addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION)
                send.clipData = ClipData.newRawUri(null, uri)
                try {
                    startActivity(Intent.createChooser(send, getString(R.string.action_share_log)))
                } catch (_: ActivityNotFoundException) {
                    toast(R.string.log_no_target)
                }
            }
        }
    }

    override fun pickStorage(option: StorageOption) {
        app.settings.storageRoot = option.root.path
        renderNative(force = false)
    }

    override fun openFolderSettings() {
        val origin = model.state.origin ?: return
        deviceRequested = false
        render()
        if (screen == Screen.WEB) web.load(origin, FOLDER_SETTINGS_PATH)
    }

    override fun setWifiOnly(enabled: Boolean) {
        app.settings.wifiOnly = enabled
        renderNative(force = false)
    }

    override fun setStartOnBoot(enabled: Boolean) {
        app.settings.startOnBoot = enabled
        renderNative(force = false)
    }

    override fun changeBattery() {
        launch(Intent(Settings.ACTION_IGNORE_BATTERY_OPTIMIZATION_SETTINGS))
    }

    override fun allowNotifications() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU && !app.settings.askedForNotifications) {
            app.settings.askedForNotifications = true
            notificationPermission.launch(Manifest.permission.POST_NOTIFICATIONS)
        } else {
            launch(Intent(Settings.ACTION_APP_NOTIFICATION_SETTINGS).putExtra(Settings.EXTRA_APP_PACKAGE, packageName))
        }
    }

    private fun askForNotificationsOnce() {
        if (Build.VERSION.SDK_INT < Build.VERSION_CODES.TIRAMISU || app.settings.askedForNotifications) return
        if (checkSelfPermission(Manifest.permission.POST_NOTIFICATIONS) == PackageManager.PERMISSION_GRANTED) return
        app.settings.askedForNotifications = true
        notificationPermission.launch(Manifest.permission.POST_NOTIFICATIONS)
    }

    private fun launch(intent: Intent) {
        try {
            startActivity(intent)
        } catch (_: ActivityNotFoundException) {
            toast(R.string.no_settings_screen)
        }
    }

    private fun toast(message: Int) {
        Toast.makeText(this, message, Toast.LENGTH_LONG).show()
    }

    // ------------------------------------------------------------ web events

    override fun onMessage(message: WebMessage) {
        when (message) {
            is WebMessage.Appearance -> {
                app.settings.setPalette(systemNight, message.palette)
                model.setPalette(systemNight, message.palette)
            }
            WebMessage.OpenDevice -> {
                deviceRequested = true
                render()
            }
            is WebMessage.OpenFile -> openFromPage(message)
            is WebMessage.Save -> saveFromPage(message)
            is WebMessage.LanAddress -> web.post(Bridge.lanAddressAnswer(message.id, LanAddresses.current(this)))
            WebMessage.Hello -> Unit
        }
    }

    private fun saveFromPage(part: WebMessage.Save) {
        saveProgress.partQueued()
        background.execute {
            val saved = runCatching { pageSave.write(part) }
            main.post {
                val failure = if (saved.isFailure) getString(R.string.download_failed) else null
                web.post(Bridge.saveAnswer(part.id, failure))
                saved.getOrNull()?.let { name ->
                    Toast.makeText(this, getString(R.string.download_saved, name), Toast.LENGTH_LONG).show()
                }
                saveProgress.partDone(last = part.last, failed = saved.isFailure)
                if (saveProgress.state == SaveProgress.State.IDLE) webRelease.workEnded()
            }
        }
    }

    private fun openFromPage(request: WebMessage.OpenFile) {
        background.execute {
            val view = OpenFile.intent(applicationContext, request.path)
            main.post {
                val failure = when {
                    view == null -> R.string.open_file_missing
                    else -> try {
                        startActivity(view)
                        null
                    } catch (_: ActivityNotFoundException) {
                        R.string.open_file_no_app
                    }
                }
                web.post(Bridge.openFileAnswer(request.id, failure?.let { getString(it) }))
            }
        }
    }

    override fun onHello() {
        flushPending()
    }

    override fun onExternalLink(uri: String) {
        if (app.isTv) {
            showAddress(uri)
            return
        }
        val view = Intent(Intent.ACTION_VIEW, uri.toUri()).addCategory(Intent.CATEGORY_BROWSABLE)
        try {
            startActivity(view)
        } catch (_: ActivityNotFoundException) {
            showAddress(uri)
        }
    }

    private fun showAddress(uri: String) {
        panel?.dismiss()
        panel = Panel.show(kit(), getString(R.string.link_title), getString(R.string.link_body), uri, getString(R.string.action_close))
    }

    override fun onDownload(url: String, cookie: String?, userAgent: String, contentDisposition: String?, mimeType: String?) {
        val origin = model.state.origin ?: return
        toast(R.string.download_started)
        background.execute {
            val result = Downloads.save(this, url, origin, cookie, userAgent, contentDisposition, mimeType)
            main.post {
                when (result) {
                    is Downloads.Result.Saved ->
                        Toast.makeText(this, getString(R.string.download_saved, result.name), Toast.LENGTH_LONG).show()
                    Downloads.Result.Failed, Downloads.Result.Refused -> toast(R.string.download_failed)
                }
            }
        }
    }

    override fun onFileChooser(callback: ValueCallback<Array<Uri>>, params: WebChromeClient.FileChooserParams): Boolean {
        fileCallback?.onReceiveValue(null)
        fileCallback = callback
        return try {
            val intent = params.createIntent()
            if (app.isTv) {
                // Many TVs answer with a placeholder, or with the photo
                // picker, which hands any other file to that placeholder.
                val found = packageManager.queryIntentActivities(intent, 0).map { it.activityInfo.packageName }
                intent.setPackage(FilePickers.choose(found) ?: throw ActivityNotFoundException())
            }
            fileChooser.launch(intent)
            true
        } catch (_: ActivityNotFoundException) {
            fileCallback = null
            toast(R.string.no_file_picker)
            false
        }
    }

    /**
     * A crashed renderer counts towards giving up; one Android reclaimed for
     * memory does not, and the page is reloaded without a word.
     */
    override fun onRendererGone(crashed: Boolean) {
        if (crashed) rendererLosses++
        val restore = web.takeRestoreUrl()
        loadedOrigin = null
        if (rendererLosses > MAX_RENDERER_LOSSES) {
            rendererGaveUp = true
            toast(R.string.renderer_failed)
            render()
            return
        }
        val origin = model.state.origin
        if (origin != null && web.create()) {
            loadedOrigin = origin
            web.load(origin, restore?.removePrefix(origin)?.ifEmpty { "/" } ?: "/")
        }
        render()
    }

    override fun onMainFrameError() {
        if (model.state.phase != Phase.RUNNING) render()
    }

    companion object {
        const val ACTION_SHOW_DEVICE = "media.scryer.weaver.action.SHOW_DEVICE"
        private val INCOMING_ACTIONS = setOf(Intent.ACTION_VIEW, Intent.ACTION_SEND, Intent.ACTION_SEND_MULTIPLE)
        private const val STATE_HANDLED = "intent_handled"
        private const val MAX_RENDERER_LOSSES = 3
        private const val WEB_RELEASE_DELAY_MS = 60_000L

        /** The web's settings panel that holds the download folders (router slug "general"). */
        private const val FOLDER_SETTINGS_PATH = "/settings/general#intermediateDir"
    }
}
