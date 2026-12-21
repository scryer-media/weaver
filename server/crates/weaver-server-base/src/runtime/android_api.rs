// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Calls whose use depends on the Android release the server runs on. An app
// process runs under a seccomp filter that kills it (SIGSYS) for a system
// call its release does not allow, rather than failing the call, so such a
// call is never made below the release that allows it.

// The first API level whose filter allows `renameat2`.
pub const RENAMEAT2_API_LEVEL: u32 = 30;

// Whether `renameat2` may be called at this API level. An unknown level is
// taken as too old.
pub fn renameat2_allowed_at(api_level: Option<u32>) -> bool {
    api_level.is_some_and(|level| level >= RENAMEAT2_API_LEVEL)
}

// Whether this process may call `renameat2`. Off Android it always may.
pub fn renameat2_allowed() -> bool {
    #[cfg(target_os = "android")]
    {
        renameat2_allowed_at(api_level())
    }
    #[cfg(not(target_os = "android"))]
    {
        true
    }
}

// The device's API level, read once from `ro.build.version.sdk`.
#[cfg(target_os = "android")]
pub fn api_level() -> Option<u32> {
    static LEVEL: std::sync::OnceLock<Option<u32>> = std::sync::OnceLock::new();
    *LEVEL.get_or_init(|| {
        let mut value = [0u8; libc::PROP_VALUE_MAX as usize];
        // SAFETY: the name is NUL-terminated, and the buffer is the
        // PROP_VALUE_MAX bytes the call may write; `c_char` has the size of
        // `u8` on every Android target.
        let length = unsafe {
            libc::__system_property_get(c"ro.build.version.sdk".as_ptr(), value.as_mut_ptr().cast())
        };
        let length = usize::try_from(length).ok()?.min(value.len());
        std::str::from_utf8(&value[..length])
            .ok()?
            .trim()
            .parse()
            .ok()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renameat2_is_called_only_from_api_30_on() {
        assert!(!renameat2_allowed_at(None));
        assert!(!renameat2_allowed_at(Some(28)));
        assert!(!renameat2_allowed_at(Some(29)));
        assert!(renameat2_allowed_at(Some(30)));
        assert!(renameat2_allowed_at(Some(36)));
    }

    #[cfg(not(target_os = "android"))]
    #[test]
    fn off_android_renameat2_is_always_allowed() {
        assert!(renameat2_allowed());
    }
}
