// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The login Weaver makes for browsers on other hosts that browse I2P sites
// through it: a pet name and a password to copy.

use weaver_server_base::random_text::letters_and_digits;

pub const BROWSING_PASSWORD_CHARS: usize = 24;

// As many of each as divide a byte's values evenly.
const WORDS: usize = 64;
#[rustfmt::skip]
const ADJECTIVES: [&str; WORDS] = [
    "amber", "autumn", "bold", "brave", "breezy", "bright", "brisk", "calm", "cheerful", "clear",
    "clever", "cosmic", "cozy", "crisp", "curious", "dapper", "eager", "early", "easy", "fancy",
    "fleet", "fond", "fresh", "friendly", "gentle", "glad", "golden", "grand", "happy", "hardy",
    "honest", "humble", "jolly", "keen", "kind", "lively", "lucky", "mellow", "merry", "mighty",
    "misty", "modest", "neat", "nimble", "noble", "patient", "peaceful", "plucky", "polite",
    "proud", "quick", "quiet", "rapid", "rustic", "silver", "smooth", "snowy", "steady", "sunny",
    "swift", "tidy", "tranquil", "warm", "wise",
];
#[rustfmt::skip]
const ANIMALS: [&str; WORDS] = [
    "alpaca", "badger", "beaver", "bison", "bobcat", "camel", "caribou", "cat", "cheetah", "condor",
    "cougar", "crane", "deer", "dolphin", "eagle", "egret", "elk", "falcon", "ferret", "finch",
    "fox", "gazelle", "gecko", "gibbon", "giraffe", "hare", "hawk", "hedgehog", "heron", "ibex",
    "iguana", "jaguar", "kestrel", "koala", "lemur", "leopard", "lion", "llama", "lynx", "magpie",
    "marmot", "marten", "moose", "newt", "ocelot", "octopus", "orca", "osprey", "otter", "owl",
    "panda", "panther", "pelican", "penguin", "puffin", "quail", "rabbit", "raccoon", "raven",
    "robin", "seal", "sparrow", "tiger", "turtle",
];

// An adjective and an animal, from the system's randomness.
pub fn new_browsing_username() -> Result<String, getrandom::Error> {
    username_from(getrandom::fill)
}

fn username_from<E>(fill: impl FnOnce(&mut [u8]) -> Result<(), E>) -> Result<String, E> {
    let mut drawn = [0u8; 2];
    fill(&mut drawn)?;
    let [adjective, animal] = drawn.map(|byte| usize::from(byte) % WORDS);
    Ok(format!("{}-{}", ADJECTIVES[adjective], ANIMALS[animal]))
}

// `BROWSING_PASSWORD_CHARS` letters and digits from the system's randomness.
pub fn new_browsing_password() -> Result<String, getrandom::Error> {
    letters_and_digits(BROWSING_PASSWORD_CHARS, getrandom::fill)
}

// Letters and digits of a pass to one site shown inside Weaver: more than 256
// bits.
const SITE_PASS_CHARS: usize = 43;

pub fn new_site_pass() -> Result<String, getrandom::Error> {
    letters_and_digits(SITE_PASS_CHARS, getrandom::fill)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn a_username_is_two_plain_words_and_every_word_is_drawn_as_often() {
        for words in [ADJECTIVES, ANIMALS] {
            assert_eq!(HashSet::from(words).len(), WORDS);
            assert!(
                words
                    .iter()
                    .all(|word| word.bytes().all(|byte| byte.is_ascii_lowercase()))
            );
        }
        assert_eq!(256 % WORDS, 0);
        let named = username_from(|bytes| {
            bytes.copy_from_slice(&[0, 255]);
            Ok::<(), ()>(())
        });
        assert_eq!(named.as_deref(), Ok("amber-turtle"));
        assert_eq!(
            username_from(|_| Err("no randomness")),
            Err("no randomness")
        );
    }

    #[test]
    fn a_password_is_24_letters_and_digits_and_new_each_time() {
        let made: HashSet<String> = (0..32).map(|_| new_browsing_password().unwrap()).collect();
        assert_eq!(made.len(), 32);
        for password in made {
            assert_eq!(password.len(), BROWSING_PASSWORD_CHARS);
            assert!(password.bytes().all(|byte| byte.is_ascii_alphanumeric()));
        }
    }
}
