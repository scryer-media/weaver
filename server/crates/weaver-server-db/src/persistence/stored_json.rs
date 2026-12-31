// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use serde::de::DeserializeOwned;

// A stored value read as `T`. What is wrong with one that does not read is
// told as `serde_json` words it: the API answers with that text.
#[cfg_attr(
    dylint_lib = "direct_json",
    allow(direct_json, reason = "the caller is told serde_json's error")
)]
pub fn from_stored<T: DeserializeOwned>(json: &str) -> Result<T, serde_json::Error> {
    weaver_json::from_str(json).or_else(|_| serde_json::from_str(json))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stored_value_that_does_not_read_keeps_its_words() {
        assert_eq!(from_stored::<Vec<u8>>("[1, 2]").unwrap(), [1, 2]);
        for damaged in ["", "[1", "{}", "[1, \"x\"]", "[1] 2"] {
            assert_eq!(
                from_stored::<Vec<u8>>(damaged).unwrap_err().to_string(),
                serde_json::from_str::<Vec<u8>>(damaged)
                    .unwrap_err()
                    .to_string()
            );
        }
    }
}
