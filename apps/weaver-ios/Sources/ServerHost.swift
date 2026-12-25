// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import Foundation
import WeaverHost

/// A folder the server is given.
enum ServerFolder: Sendable {
    case data
    case logs
    case incomplete
    case complete
}

/// Why the server is not running.
enum ServerFailure: Error, Equatable, Sendable {
    case folder(ServerFolder, CocoaError.Code)
    case environment(errno: Int32)
    case workingDirectory
    case exited(status: Int32)
    case deviceCookie
}

/// Runs the Weaver server inside this app and keeps what the screens show current.
@MainActor
final class ServerHost: ObservableObject {
    enum State: Equatable {
        case starting
        case running(Origin)
        case failed(ServerFailure)
        case stopped
    }

    /// What the server has said about the app's own session.
    enum DeviceSession: Equatable {
        case pending
        case held(DeviceToken)
        /// The server asks for the setup code it sends instead.
        case unavailable(DeviceSessionFailure)
    }

    @Published private(set) var state: State = .starting
    @Published private(set) var session: DeviceSession = .pending
    @Published private(set) var setupCode: SetupCode?

    /// Set by the one start. Kept for as long as the app, as the server may still hold it.
    private var relay: MessageRelay?

    /// Starts the server once; later calls do nothing.
    func start() {
        guard relay == nil else { return }
        let relay = MessageRelay { [weak self] message in
            DispatchQueue.main.async { MainActor.assumeIsolated { self?.handle(message) } }
        }
        self.relay = relay
        let thread = Thread { [weak self] in
            let ended = Self.run(relay)
            DispatchQueue.main.async { MainActor.assumeIsolated { self?.finish(ended) } }
        }
        thread.name = "weaver-server"
        // As much as the main thread the server runs on elsewhere.
        thread.stackSize = 8 * 1024 * 1024
        thread.start()
    }

    /// Asks a server that is up to stop. The state follows once it has.
    func stop() {
        switch state {
        case .starting, .running:
            weaver_host_stop()
        case .failed, .stopped:
            break
        }
    }

    private func handle(_ message: HostMessage) {
        switch message {
        case .ready(let origin):
            state = .running(origin)
        case .setupCode(let code):
            setupCode = code
        case .setupComplete:
            setupCode = nil
        case .deviceSession(let token):
            session = .held(token)
        case .deviceSessionUnavailable(let reason):
            session = .unavailable(reason)
        case .activity, .finished:
            // No screen shows these.
            break
        }
    }

    private func finish(_ ended: Result<Void, ServerFailure>) {
        session = .pending
        setupCode = nil
        switch ended {
        case .success:
            state = .stopped
        case .failure(let failure):
            state = .failed(failure)
        }
    }

    /// Prepares the folders and the environment, then runs the server until it stops. Server thread only.
    private nonisolated static func run(_ relay: MessageRelay) -> Result<Void, ServerFailure> {
        let layout = ServerLayout()
        do throws(ServerFailure) {
            try layout.prepare()
        } catch {
            return .failure(error)
        }
        let status = weaver_host_run(layout.config.path, ServerLayout.anyPort, { context, json, length in
            guard let context, let json else { return }
            // A longer message is dropped, so it is not copied either.
            guard length <= HostMessage.maxBytes else { return }
            Unmanaged<MessageRelay>.fromOpaque(context).takeUnretainedValue().receive(Data(bytes: json, count: length))
        }, Unmanaged.passUnretained(relay).toOpaque())
        return status == 0 ? .success(()) : .failure(.exited(status: status))
    }
}

/// Hands each message the server sends, in order, to the app.
private final class MessageRelay: Sendable {
    private let deliver: @Sendable (HostMessage) -> Void

    init(deliver: @escaping @Sendable (HostMessage) -> Void) {
        self.deliver = deliver
    }

    func receive(_ json: Data) {
        if let message = HostMessage(json: json) { deliver(message) }
    }
}

/// Where the server keeps its files, and the environment that tells it so.
private struct ServerLayout {
    /// Any free port: the server says which one it took when it is ready.
    static let anyPort: UInt16 = 0

    /// The app's container, as the filesystem spells it: the server saves some
    /// paths in that spelling, and all of them must start alike. The system
    /// gives the container a new path with each install.
    let root: URL = {
        let home = URL.homeDirectory
        guard let real = realpath(home.path, nil) else { return home }
        defer { free(real) }
        return URL(filePath: String(cString: real), directoryHint: .isDirectory)
    }()

    var data: URL { root.appending(path: "Library/Application Support", directoryHint: .isDirectory) }
    var temporary: URL { root.appending(path: "tmp", directoryHint: .isDirectory) }
    var incomplete: URL { root.appending(path: "Documents/incomplete", directoryHint: .isDirectory) }
    var complete: URL { root.appending(path: "Documents/complete", directoryHint: .isDirectory) }

    var logs: URL { data.appending(path: "logs", directoryHint: .isDirectory) }

    /// Named in full, so the data folder Weaver shows is a real path.
    var config: URL { data.appending(path: "weaver.toml", directoryHint: .notDirectory) }

    func prepare() throws(ServerFailure) {
        try create(.data, at: data)
        try create(.logs, at: logs)
        try create(.incomplete, at: incomplete)
        try create(.complete, at: complete)

        try set("HOME", data.path)
        try set("TMPDIR", temporary.path)
        try set("WEAVER_HTTP_BIND_ADDRESS", Origin.loopback)
        try set("WEAVER_ACCESS_MODE", "authenticated")
        try set("WEAVER_DEVICE_SESSION", "1")
        try set("WEAVER_LOG_FILE", logs.appending(path: "weaver.log", directoryHint: .notDirectory).path)
        // Saved paths under an earlier container are moved to this one.
        try set("WEAVER_APP_ROOT", root.path)
        try set("WEAVER_INTERMEDIATE_DIR", incomplete.path)
        try set("WEAVER_COMPLETE_DIR", complete.path)
        try set("WEAVER_TORRENTS", "0")

        guard FileManager.default.changeCurrentDirectoryPath(data.path) else { throw .workingDirectory }
    }

    private func create(_ folder: ServerFolder, at url: URL) throws(ServerFailure) {
        do {
            try FileManager.default.createDirectory(at: url, withIntermediateDirectories: true)
        } catch {
            throw .folder(folder, (error as? CocoaError)?.code ?? .fileWriteUnknown)
        }
    }

    private func set(_ name: String, _ value: String) throws(ServerFailure) {
        guard setenv(name, value, 1) == 0 else { throw .environment(errno: errno) }
    }
}
