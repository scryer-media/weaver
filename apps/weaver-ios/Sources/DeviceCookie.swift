// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import Foundation

/// The cookie that makes this app's web view the owner of the server it runs.
enum DeviceCookie {
    private static let name = "weaver_device"
    private static let attributes = "Path=/; HttpOnly; SameSite=Strict"

    /// Nil when the system did not keep every attribute.
    static func make(_ token: DeviceToken, for origin: Origin) -> HTTPCookie? {
        let header = ["Set-Cookie": "\(name)=\(token.value); \(attributes)"]
        guard let cookie = HTTPCookie.cookies(withResponseHeaderFields: header, for: origin.url).first,
              cookie.name == name, cookie.value == token.value, cookie.path == "/",
              cookie.isHTTPOnly, cookie.sameSitePolicy == .sameSiteStrict
        else { return nil }
        return cookie
    }
}
