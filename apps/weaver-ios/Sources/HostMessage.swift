// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import Foundation

/// A value that is never written anywhere: every way to print it is masked.
protocol Secret: Equatable, Sendable, CustomStringConvertible, CustomDebugStringConvertible, CustomReflectable {
    var value: String { get }
}

extension Secret {
    var description: String { "\(Self.self)(****)" }
    var debugDescription: String { description }
    var customMirror: Mirror { Mirror(self, children: EmptyCollection<Mirror.Child>()) }
}

/// What makes the app's own web view the owner of the server it runs.
struct DeviceToken: Secret {
    let value: String

    /// 32 bytes in lower-case hex.
    init?(_ value: String) {
        let hex = value.utf8.allSatisfy { byte in
            (UInt8(ascii: "0")...UInt8(ascii: "9")).contains(byte) || (UInt8(ascii: "a")...UInt8(ascii: "f")).contains(byte)
        }
        guard value.utf8.count == 64, hex else { return nil }
        self.value = value
    }
}

/// The code that creates the administrator when the app holds no token.
struct SetupCode: Secret {
    private static let maxLength = 32

    let value: String

    init?(_ value: String) {
        let known = value.utf8.allSatisfy { byte in
            (UInt8(ascii: "0")...UInt8(ascii: "9")).contains(byte) || (UInt8(ascii: "a")...UInt8(ascii: "z")).contains(byte) ||
                (UInt8(ascii: "A")...UInt8(ascii: "Z")).contains(byte) || byte == UInt8(ascii: "-")
        }
        guard (1...Self.maxLength).contains(value.utf8.count), known else { return nil }
        self.value = value
    }
}

/// Why the server opened no device session. Setup then asks for the code instead.
enum DeviceSessionFailure: String, Decodable, Sendable {
    case randomUnavailable = "random_unavailable"
}

enum FinishStatus: String, Decodable, Sendable {
    case complete
    case partial
    case failed
}

/// One message the server sends the app.
enum HostMessage: Sendable {
    case ready(Origin)
    case setupCode(SetupCode)
    case setupComplete
    case deviceSession(DeviceToken)
    case deviceSessionUnavailable(DeviceSessionFailure)
    case activity(active: UInt32, downBps: UInt64, upBps: UInt64, paused: Bool)
    case finished(id: UInt64, name: String, status: FinishStatus)

    /// Longest message kept; a longer one is dropped.
    static let maxBytes = 16 * 1024

    /// Nil for a message that does not parse, names an unknown type or
    /// carries a value outside its bounds.
    init?(json: Data) {
        guard json.count <= Self.maxBytes, let record = try? JSONDecoder().decode(Record.self, from: json) else { return nil }
        self = record.message
    }
}

private struct Record: Decodable {
    private enum Kind: String, Decodable {
        case ready
        case setupCode = "setup_code"
        case setupComplete = "setup_complete"
        case deviceSession = "device_session"
        case deviceSessionUnavailable = "device_session_unavailable"
        case activity
        case finished
    }

    private enum Key: String, CodingKey {
        case type, address, code, token, reason, active, paused, id, name, status
        case downBps = "down_bps"
        case upBps = "up_bps"
    }

    let message: HostMessage

    init(from decoder: Decoder) throws {
        let fields = try decoder.container(keyedBy: Key.self)

        func checked<Value>(_ key: Key, _ make: (String) -> Value?) throws -> Value {
            guard let value = make(try fields.decode(String.self, forKey: key)) else {
                throw DecodingError.dataCorruptedError(forKey: key, in: fields, debugDescription: "out of bounds")
            }
            return value
        }

        switch try fields.decode(Kind.self, forKey: .type) {
        case .ready:
            message = .ready(try checked(.address, Origin.init(address:)))
        case .setupCode:
            message = .setupCode(try checked(.code, SetupCode.init))
        case .setupComplete:
            message = .setupComplete
        case .deviceSession:
            message = .deviceSession(try checked(.token, DeviceToken.init))
        case .deviceSessionUnavailable:
            message = .deviceSessionUnavailable(try fields.decode(DeviceSessionFailure.self, forKey: .reason))
        case .activity:
            message = .activity(
                active: try fields.decode(UInt32.self, forKey: .active),
                downBps: try fields.decode(UInt64.self, forKey: .downBps),
                upBps: try fields.decode(UInt64.self, forKey: .upBps),
                paused: try fields.decode(Bool.self, forKey: .paused)
            )
        case .finished:
            message = .finished(
                id: try fields.decode(UInt64.self, forKey: .id),
                name: try fields.decode(String.self, forKey: .name),
                status: try fields.decode(FinishStatus.self, forKey: .status)
            )
        }
    }
}
