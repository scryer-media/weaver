// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Facts about one server that only its own answers can establish.
//
// A download lane's connect exchange is pure latency: every command in it is
// a round trip that runs before the first article byte can be asked for. The
// minimum RFC 3977/4643 needs for `BODY <message-id>` is the greeting and
// AUTHINFO USER/PASS — four round trips including the TCP handshake. Nothing
// else is ever sent at setup, and in particular `MODE READER` never is: it is
// only meaningful to a dual-mode (transit + reader) server that starts in
// transit mode, weaver never feeds, and RFC 3977 forbids it after AUTHINFO.
// Paying a fifth round trip on every connection to every provider to guard
// against that is a bad trade. A posting connection asks `CAPABILITIES`
// once per server instead, and the server's answer to `POST` itself is what
// settles whether it takes posts.
//
// What is recorded here instead is the far narrower set of things a server
// can only tell us by refusing something:
//
// - It insists on a selected group even for a message-id fetch (412), which
//   RFC 3977 does not require of it. Later connections then spend the GROUP
//   round trip, and only for that server.
// - It does not implement `STAT`, or does not implement `HEAD` (500).
//   The existence probe uses whichever of the two the server does answer, and
//   settles for the one verdict when only one is available.
// - Whether it takes posts: what its `CAPABILITIES` listing says, and then
//   what it answered to `POST` (340, or 440 or 500).
//
// Refusals of this kind are answers, not faults: the connection that received
// one is still perfectly healthy and keeps being used.
//
// The map is process-lifetime and deliberately not persisted: it is a
// property of the server as it is answering right now, cheap to relearn, and
// wrong to carry across a restart that may have moved the endpoint.

use std::collections::HashMap;
use std::sync::{OnceLock, RwLock};

// What one server has proven about itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerCapabilities {
    // The server refused a message-id fetch for want of a selected group.
    pub requires_group: bool,
    // The server answers `STAT`. Assumed until it says otherwise.
    pub stat: bool,
    // The server answers `HEAD`. Assumed until it says otherwise.
    pub head: bool,
    // What the server has shown about taking posts.
    pub posting: Posting,
}

impl Default for ServerCapabilities {
    fn default() -> Self {
        Self {
            requires_group: false,
            stat: true,
            head: true,
            posting: Posting::Unknown,
        }
    }
}

// What one server has shown about taking posts.
//
// The `CAPABILITIES` listing is advisory (RFC 3977 5.1.2: the greeting, and
// so any up-front claim, "has turned out in practice to be insufficient"),
// so it only ever fills in `Unknown`. The server's answer to `POST` is the
// final word: a 340 is `Accepted` whatever the listing said, and a later 440
// or 500 is `Refused` whatever came before.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Posting {
    // Nothing is known yet.
    #[default]
    Unknown,
    // The `CAPABILITIES` listing has a `POST` line.
    Advertised,
    // The `CAPABILITIES` listing has no `POST` line.
    NotAdvertised,
    // The server answered `POST` with 340.
    Accepted,
    // The server answered `POST` with 440 or 500.
    Refused,
}

// Whether `code` is a server saying it does not implement the command at all,
// rather than answering it.
//
// Only 500, "command not recognized", says that. Every other refusal is about
// the one request, the article or the session, not about the command, and
// none of them may retire `STAT` or `HEAD` for the rest of the process:
//
// - 501 is a syntax error in the request just sent. A server that implements
//   the command perfectly well answers it to a message-id it cannot parse,
//   so one odd id in a batch must not push every later probe onto the
//   slower path.
// - 502 is admission — a connection limit or an access denial.
// - 480 is authentication, in both directions.
// - 430 is simply the article not being here.
// - 412 is the missing group, which is recorded separately.
pub fn is_command_unsupported(code: u16) -> bool {
    code == 500
}

type CapabilityMap = RwLock<HashMap<(String, u16), ServerCapabilities>>;

fn registry() -> &'static CapabilityMap {
    static REGISTRY: OnceLock<CapabilityMap> = OnceLock::new();
    REGISTRY.get_or_init(|| RwLock::new(HashMap::new()))
}

// What this host has proven. Unknown servers start fully capable.
pub fn capabilities_for(host: &str, port: u16) -> ServerCapabilities {
    // A poisoned lock only means some thread panicked while holding it; the
    // map itself is a plain value, so reading through the poison is safe and
    // strictly better than refusing to connect.
    let map = match registry().read() {
        Ok(map) => map,
        Err(poisoned) => poisoned.into_inner(),
    };
    map.get(&(host.to_string(), port))
        .copied()
        .unwrap_or_default()
}

// Whether this host has proven it refuses message-id fetches without a
// selected group. Lanes skip the GROUP round trip unless it has.
pub fn requires_group_selection(host: &str, port: u16) -> bool {
    capabilities_for(host, port).requires_group
}

// Whether `STAT` is worth sending to this host.
pub fn supports_stat(host: &str, port: u16) -> bool {
    capabilities_for(host, port).stat
}

// Whether `HEAD` is worth sending to this host.
pub fn supports_head(host: &str, port: u16) -> bool {
    capabilities_for(host, port).head
}

// Record that this host must have a group selected before a message-id
// fetch. Returns true the first time, so the caller can log it exactly once.
pub fn note_group_required(host: &str, port: u16) -> bool {
    update(host, port, |caps| {
        let changed = !caps.requires_group;
        caps.requires_group = true;
        changed
    })
}

// Record that this host does not implement `STAT`. Returns true the first
// time.
pub fn note_stat_unsupported(host: &str, port: u16) -> bool {
    update(host, port, |caps| {
        let changed = caps.stat;
        caps.stat = false;
        changed
    })
}

// Record that this host does not implement `HEAD`. Returns true the first
// time.
pub fn note_head_unsupported(host: &str, port: u16) -> bool {
    update(host, port, |caps| {
        let changed = caps.head;
        caps.head = false;
        changed
    })
}

// What this host has shown about taking posts.
pub fn posting_for(host: &str, port: u16) -> Posting {
    capabilities_for(host, port).posting
}

// Record what this host's `CAPABILITIES` listing says about `POST`. Only an
// `Unknown` host moves: the listing never overrides an answer to `POST`.
pub fn note_posting_advertised(host: &str, port: u16, advertised: bool) {
    update(host, port, |caps| {
        if caps.posting == Posting::Unknown {
            caps.posting = if advertised {
                Posting::Advertised
            } else {
                Posting::NotAdvertised
            };
        }
        false
    });
}

// Record that this host answered `POST` with 340.
pub fn note_posting_accepted(host: &str, port: u16) {
    update(host, port, |caps| {
        caps.posting = Posting::Accepted;
        false
    });
}

// Record that this host answered `POST` with 440 or 500. Returns true the
// first time, so the caller can log it exactly once.
pub fn note_posting_refused(host: &str, port: u16) -> bool {
    update(host, port, |caps| {
        let changed = caps.posting != Posting::Refused;
        caps.posting = Posting::Refused;
        changed
    })
}

fn update(host: &str, port: u16, apply: impl FnOnce(&mut ServerCapabilities) -> bool) -> bool {
    let mut map = match registry().write() {
        Ok(map) => map,
        Err(poisoned) => poisoned.into_inner(),
    };
    let entry = map.entry((host.to_string(), port)).or_default();
    apply(entry)
}

// Forget what a host proved. Tests own a port for their lifetime, so this
// keeps one scripted server's verdict out of the next test's connect.
#[cfg(test)]
pub(crate) fn forget(host: &str, port: u16) {
    let mut map = match registry().write() {
        Ok(map) => map,
        Err(poisoned) => poisoned.into_inner(),
    };
    map.remove(&(host.to_string(), port));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unknown_server_is_assumed_fully_capable() {
        let caps = capabilities_for("unknown.invalid", 119);
        assert_eq!(caps, ServerCapabilities::default());
        assert!(!caps.requires_group);
        assert!(caps.stat);
        assert!(caps.head);
        assert_eq!(caps.posting, Posting::Unknown);
    }

    #[test]
    fn the_listing_only_fills_in_an_unknown_server() {
        let host = "listing.invalid";
        forget(host, 119);
        note_posting_advertised(host, 119, false);
        assert_eq!(posting_for(host, 119), Posting::NotAdvertised);
        // A second listing does not change the first.
        note_posting_advertised(host, 119, true);
        assert_eq!(posting_for(host, 119), Posting::NotAdvertised);
        assert_eq!(posting_for(host, 563), Posting::Unknown, "ports differ");

        forget(host, 119);
        note_posting_advertised(host, 119, true);
        assert_eq!(posting_for(host, 119), Posting::Advertised);
        forget(host, 119);
    }

    #[test]
    fn the_answer_to_post_is_the_final_word() {
        let host = "answers.invalid";
        forget(host, 119);
        // A 340 overrides a listing without POST.
        note_posting_advertised(host, 119, false);
        note_posting_accepted(host, 119);
        assert_eq!(posting_for(host, 119), Posting::Accepted);
        // A listing after the answer changes nothing.
        note_posting_advertised(host, 119, false);
        assert_eq!(posting_for(host, 119), Posting::Accepted);
        // A later refusal overrides the 340, once.
        assert!(note_posting_refused(host, 119));
        assert!(!note_posting_refused(host, 119));
        assert_eq!(posting_for(host, 119), Posting::Refused);
        // And a 340 after that overrides the refusal.
        note_posting_accepted(host, 119);
        assert_eq!(posting_for(host, 119), Posting::Accepted);
        assert!(note_posting_refused(host, 119));
        // A refusal overrides an advertised listing too.
        forget(host, 119);
        note_posting_advertised(host, 119, true);
        assert!(note_posting_refused(host, 119));
        assert_eq!(posting_for(host, 119), Posting::Refused);
        // Posting knowledge leaves the other facts alone.
        let caps = capabilities_for(host, 119);
        assert!(caps.stat && caps.head && !caps.requires_group);
        forget(host, 119);
    }

    #[test]
    fn only_500_means_the_command_is_missing() {
        assert!(is_command_unsupported(500));
        // A 501 is a syntax error in one request, so one unparseable
        // message-id must not retire the command; a full connection-limit
        // answer is about admission, a 480 is about credentials, a 430 is
        // the article simply not being here, and a 412 is the missing group.
        // None of them retire a command.
        assert!(!is_command_unsupported(501));
        assert!(!is_command_unsupported(502));
        assert!(!is_command_unsupported(480));
        assert!(!is_command_unsupported(430));
        assert!(!is_command_unsupported(412));
    }

    #[test]
    fn a_requirement_is_recorded_once_and_stays_recorded() {
        let host = "sticky.invalid";
        forget(host, 119);
        assert!(note_group_required(host, 119));
        assert!(!note_group_required(host, 119));
        assert!(requires_group_selection(host, 119));
        assert!(supports_stat(host, 119), "STAT is untouched by the group");
        assert!(
            !requires_group_selection(host, 563),
            "ports are distinct servers"
        );
        forget(host, 119);
        assert!(!requires_group_selection(host, 119));
    }

    #[test]
    fn a_retired_command_does_not_retire_the_other_one() {
        let host = "commands.invalid";
        forget(host, 119);
        assert!(note_stat_unsupported(host, 119));
        assert!(!note_stat_unsupported(host, 119));
        assert!(!supports_stat(host, 119));
        assert!(supports_head(host, 119));
        assert!(note_head_unsupported(host, 119));
        assert!(!supports_head(host, 119));
        assert!(
            !requires_group_selection(host, 119),
            "a missing command says nothing about groups"
        );
        forget(host, 119);
    }
}
