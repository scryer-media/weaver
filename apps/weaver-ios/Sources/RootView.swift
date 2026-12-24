// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import SwiftUI

/// Shows the web screen while the server runs, and the server's state otherwise.
struct RootView: View {
    @ObservedObject var host: ServerHost

    var body: some View {
        switch host.state {
        case .starting:
            StateScreen(status: .starting)
        case .running(let origin):
            running(origin)
        case .failed(let failure):
            StateScreen(status: .failed(failure))
        case .stopped:
            StateScreen(status: .stopped)
        }
    }

    @ViewBuilder
    private func running(_ origin: Origin) -> some View {
        switch access(to: origin) {
        case .pending:
            StateScreen(status: .starting)
        case .open(let cookie):
            // The page reaches every edge; a setup code keeps the top one.
            VStack(spacing: 0) {
                if let code = host.setupCode { SetupCodeBar(code: code) }
                WebScreen(origin: origin, cookie: cookie)
                    .ignoresSafeArea(edges: host.setupCode == nil ? .all : [.horizontal, .bottom])
            }
            .background(Color(uiColor: .systemBackground))
        case .failed(let failure):
            StateScreen(status: .failed(failure))
        }
    }

    /// How the web screen gets in, once the server has said.
    private enum Access {
        case pending
        case open(HTTPCookie?)
        case failed(ServerFailure)
    }

    private func access(to origin: Origin) -> Access {
        switch host.session {
        case .pending:
            return .pending
        case .held(let token):
            guard let cookie = DeviceCookie.make(token, for: origin) else { return .failed(.deviceCookie) }
            return .open(cookie)
        case .unavailable:
            return .open(nil)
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
        .padding()
        .background(Color(uiColor: .secondarySystemBackground))
        .accessibilityElement(children: .combine)
    }
}

/// The app name and the state of the server.
private struct StateScreen: View {
    enum Status {
        case starting
        case stopped
        case failed(ServerFailure)
    }

    let status: Status

    var body: some View {
        VStack(spacing: 8) {
            Text(verbatim: "Weaver").font(.title)
            switch status {
            case .starting:
                Text("Starting")
            case .stopped:
                Text("Stopped")
            case .failed(let failure):
                Text("Stopped after a problem")
                Text(verbatim: failure.text).foregroundStyle(.secondary)
            }
        }
        .multilineTextAlignment(.center)
        .padding()
        .frame(maxWidth: .infinity, maxHeight: .infinity)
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
