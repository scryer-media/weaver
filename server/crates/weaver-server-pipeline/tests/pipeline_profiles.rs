// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Other pipeline fixtures set the process-wide WireGuard socket buffers at
// startup. Give the tests that observe these buffers their own process.
mod pipeline {
    mod tests {
        mod hardware_profile;
    }
}
