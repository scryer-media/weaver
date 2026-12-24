// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import Foundation

/// The address the server in this app listens on.
struct Origin: Equatable, Sendable {
    /// The one loopback address the server is told to bind.
    static let loopback = "127.0.0.1"

    let port: UInt16
    let url: URL

    /// `host:port`, accepted only for the loopback host this app asked for.
    init?(address: String) {
        guard let separator = address.lastIndex(of: ":"), address[..<separator] == Self.loopback else { return nil }
        let digits = address[address.index(after: separator)...]
        guard digits.utf8.allSatisfy({ (UInt8(ascii: "0")...UInt8(ascii: "9")).contains($0) }),
              let port = UInt16(digits), port > 0,
              let url = URL(string: "http://\(Self.loopback):\(port)/")
        else { return nil }
        self.port = port
        self.url = url
    }

    /// True only for an http URL on exactly this origin, with no user info.
    func contains(_ url: URL) -> Bool {
        guard let parts = URLComponents(url: url, resolvingAgainstBaseURL: true) else { return false }
        return parts.scheme?.lowercased() == "http" && parts.user == nil && parts.password == nil &&
            parts.host == Self.loopback && (parts.port ?? 80) == Int(port)
    }
}

/// Where a URL points, from the point of view of the web screen.
enum LinkTarget {
    /// A page or resource of the local server.
    case local
    /// Something a browser or mail app should open.
    case external(URL)
    /// Anything else; never opened.
    case refused

    init(_ url: URL?, origin: Origin?) {
        guard let url, let origin else {
            self = .refused
            return
        }
        if origin.contains(url) {
            self = .local
            return
        }
        guard let parts = URLComponents(url: url, resolvingAgainstBaseURL: true) else {
            self = .refused
            return
        }
        switch parts.scheme?.lowercased() {
        case "https", "http":
            let named = parts.host?.isEmpty == false && parts.user == nil && parts.password == nil
            self = named ? .external(url) : .refused
        case "mailto":
            self = .external(url)
        default:
            self = .refused
        }
    }
}
