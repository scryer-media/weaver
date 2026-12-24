// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import SwiftUI

@main
struct WeaverApp: App {
    @StateObject private var host = ServerHost()

    var body: some Scene {
        WindowGroup {
            RootView(host: host)
                .onAppear { host.start() }
                .onReceive(NotificationCenter.default.publisher(for: UIApplication.willTerminateNotification)) { _ in host.stop() }
        }
    }
}
