// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import SwiftUI
import WebKit

/// The web view showing the local server.
struct WebScreen: UIViewRepresentable {
    let origin: Origin
    /// Nil when the server opened no device session.
    let cookie: HTTPCookie?

    /// The system's own name for a web view, then this app's.
    private static let agentName = "Mobile/15E148 WeaverIOS/1"

    func makeCoordinator() -> Coordinator { Coordinator() }

    func makeUIView(context: Context) -> WKWebView {
        let configuration = WKWebViewConfiguration()
        // How the page knows it is in this app, and may draw to every edge.
        configuration.applicationNameForUserAgent = Self.agentName
        let view = WKWebView(frame: .zero, configuration: configuration)
        view.navigationDelegate = context.coordinator
        view.allowsBackForwardNavigationGestures = true
        // The page pads itself clear of the bars; the web view adds nothing.
        view.scrollView.contentInsetAdjustmentBehavior = .never
        // The page fills the screen and scrolls inside itself.
        view.scrollView.bounces = false
        // Until the page draws, the screen behind shows, not a white sheet.
        view.isOpaque = false
        view.backgroundColor = .clear
        view.scrollView.backgroundColor = .clear
        return view
    }

    func updateUIView(_ view: WKWebView, context: Context) {
        context.coordinator.show(origin, cookie: cookie, in: view)
    }

    /// The cookie goes with the server.
    static func dismantleUIView(_ view: WKWebView, coordinator: Coordinator) {
        coordinator.close(view)
    }

    @MainActor
    final class Coordinator: NSObject, WKNavigationDelegate {
        private var origin: Origin?
        private var cookie: HTTPCookie?

        /// Puts the cookie in place, then loads the server's page if it is not the one shown.
        func show(_ origin: Origin, cookie: HTTPCookie?, in view: WKWebView) {
            let moved = self.origin != origin
            guard moved || self.cookie?.value != cookie?.value else { return }
            let old = self.cookie
            self.origin = origin
            self.cookie = cookie
            let load: @MainActor @Sendable () -> Void = { [weak self, weak view] in
                // A later origin, or the end of this view, may have come first.
                guard moved, self?.origin == origin else { return }
                _ = view?.load(URLRequest(url: origin.url))
            }
            let store = view.configuration.websiteDataStore.httpCookieStore
            if let cookie {
                store.setCookie(cookie, completionHandler: load)
            } else if let old {
                store.delete(old, completionHandler: load)
            } else {
                load()
            }
        }

        func close(_ view: WKWebView) {
            view.stopLoading()
            if let cookie { view.configuration.websiteDataStore.httpCookieStore.delete(cookie) }
            origin = nil
            cookie = nil
        }

        func webView(_ webView: WKWebView, decidePolicyFor navigationAction: WKNavigationAction) async -> WKNavigationActionPolicy {
            switch LinkTarget(navigationAction.request.url, origin: origin) {
            case .local:
                // A link for a new window opens in this one.
                if navigationAction.targetFrame == nil {
                    webView.load(navigationAction.request)
                    return .cancel
                }
                return .allow
            case .external(let url):
                // A frame inside the page sends nobody to the browser.
                if navigationAction.targetFrame?.isMainFrame ?? true {
                    _ = await UIApplication.shared.open(url)
                }
                return .cancel
            case .refused:
                return .cancel
            }
        }
    }
}
