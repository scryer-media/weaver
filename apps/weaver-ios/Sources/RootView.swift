// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import SwiftUI

/// Shows the web screen while the server runs, and the server's state otherwise.
/// The splash covers both until there is something to see.
struct RootView: View {
    @ObservedObject var host: ServerHost
    @State private var page: PageLoad = .loading
    @Environment(\.accessibilityReduceMotion) private var reduceMotion

    var body: some View {
        let screen = screen
        let covered = isCovered(screen)
        ZStack {
            content(screen)
            // The animation reaches the splash only, not the screen under it.
            ZStack {
                if covered { SplashScreen().transition(.opacity) }
            }
            .frame(maxWidth: .infinity, maxHeight: .infinity)
            .animation(reduceMotion ? nil : .easeOut(duration: 0.25), value: covered)
        }
        .frame(maxWidth: .infinity, maxHeight: .infinity)
        .background(Color.ground, ignoresSafeAreaEdges: .all)
    }

    @ViewBuilder
    private func content(_ screen: Screen) -> some View {
        switch screen {
        case .starting:
            Color.ground.ignoresSafeArea()
        case .web(let origin, let cookie):
            // The page reaches every edge; a setup code keeps the top one.
            VStack(spacing: 0) {
                if let code = host.setupCode { SetupCodeBar(code: code) }
                WebScreen(origin: origin, cookie: cookie, page: $page)
                    .ignoresSafeArea(edges: host.setupCode == nil ? .all : [.horizontal, .bottom])
            }
        case .stopped:
            StateScreen(status: .stopped)
        case .failed(let failure):
            StateScreen(status: .failed(failure))
        }
    }

    /// What is under the splash.
    private enum Screen {
        /// The server is not up, or has not said how the web screen gets in.
        case starting
        case web(Origin, HTTPCookie?)
        case stopped
        case failed(ServerFailure)
    }

    private var screen: Screen {
        switch host.state {
        case .starting:
            return .starting
        case .running(let origin):
            return web(at: origin)
        case .stopped:
            return .stopped
        case .failed(let failure):
            return .failed(failure)
        }
    }

    private func web(at origin: Origin) -> Screen {
        switch host.session {
        case .pending:
            return .starting
        case .held(let token):
            guard let cookie = DeviceCookie.make(token, for: origin) else { return .failed(.deviceCookie) }
            return .web(origin, cookie)
        case .unavailable:
            return .web(origin, nil)
        }
    }

    private func isCovered(_ screen: Screen) -> Bool {
        switch screen {
        case .starting:
            return true
        case .web:
            switch page {
            case .loading: return true
            case .shown: return false
            }
        case .stopped, .failed:
            return false
        }
    }
}

/// The code that setup asks for.
private struct SetupCodeBar: View {
    let code: SetupCode

    var body: some View {
        HStack {
            Text("Setup code")
            Spacer()
            Text(verbatim: code.value)
                .font(.body.monospaced())
                .textSelection(.enabled)
        }
        .foregroundStyle(Color.ink)
        .padding()
        // The tint runs on under the status bar; the text stays below it.
        .background(Color.ink.opacity(0.08), ignoresSafeAreaEdges: [.top, .horizontal])
        .accessibilityElement(children: .combine)
    }
}

/// The app name and why the server is not running.
private struct StateScreen: View {
    enum Status {
        case stopped
        case failed(ServerFailure)
    }

    let status: Status

    var body: some View {
        VStack(spacing: 8) {
            Image.lockup
                .accessibilityHidden(true)
                .padding(.bottom, 16)
            switch status {
            case .stopped:
                Text("Stopped")
            case .failed(let failure):
                Text("Stopped after a problem")
                Text(verbatim: failure.text).foregroundStyle(Color.ink.opacity(0.7))
            }
        }
        .foregroundStyle(Color.ink)
        .multilineTextAlignment(.center)
        .padding()
        .frame(maxWidth: .infinity, maxHeight: .infinity)
        .background(Color.ground, ignoresSafeAreaEdges: .all)
    }
}

private extension ServerFailure {
    var text: String {
        switch self {
        case .folder(let folder, let code):
            return "Could not create the \(folder.text) folder: \(CocoaError(code).localizedDescription)"
        case .environment(let errno):
            return "Could not set the server's environment: \(String(cString: strerror(errno)))"
        case .workingDirectory:
            return "Could not open the data folder."
        case .exited(let status):
            return "The server exited with status \(status)."
        case .deviceCookie:
            return "Could not set the device cookie."
        }
    }
}

private extension ServerFolder {
    var text: String {
        switch self {
        case .data: return "data"
        case .logs: return "logs"
        case .incomplete: return "incomplete"
        case .complete: return "complete"
        }
    }
}
