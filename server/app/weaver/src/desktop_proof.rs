// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// How the desktop wrapper knows the server on its port is the one it started.
//
// Any local program can listen on the wrapper's port and answer with a page
// that looks like Weaver's. So the wrapper makes a secret for each server it
// starts and hands it over on the server's standard input, an anonymous pipe
// only the two processes hold. To ask who is listening it sends a fresh nonce;
// only a holder of the secret can answer with its HMAC. The secret is never on
// the socket, in an argument, in the environment or in a file.
//
// Both `weaver` and `weaver-tray` compile this file, so the two halves of the
// protocol cannot drift apart.
#![allow(
    dead_code,
    reason = "the wrapper asks and the server answers; neither binary uses both halves"
)]

use std::io::{PipeReader, Read, Write};
use std::process::Command;

use aws_lc_rs::hmac;
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;

// Where the server answers, and the one query parameter it takes.
pub(crate) const PROOF_PATH: &str = "/api/desktop/proof";
const NONCE_QUERY: &str = "nonce=";

// Tells the server its standard input carries a secret. It says only that one
// is there: a server started from a terminal never waits for input.
pub(crate) const SECRET_ON_STDIN_ENV: &str = "WEAVER_DESKTOP_SECRET_ON_STDIN";

const SECRET_BYTES: usize = 32;
const NONCE_BYTES: usize = 32;
// The length of a nonce as unpadded base64.
const NONCE_TEXT_BYTES: usize = 43;

// Why a secret or nonce could not be made or passed on.
#[derive(Debug)]
pub(crate) enum ProofFault {
    NoRandomness(getrandom::Error),
    NotHandedOver(std::io::Error),
    NotReceived(std::io::Error),
}

impl std::fmt::Display for ProofFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoRandomness(error) => {
                write!(f, "the operating system gave no random bytes: {error}")
            }
            Self::NotHandedOver(error) => {
                write!(
                    f,
                    "the desktop secret could not be handed to the server: {error}"
                )
            }
            Self::NotReceived(error) => {
                write!(
                    f,
                    "the desktop app's secret was not on standard input: {error}"
                )
            }
        }
    }
}

impl std::error::Error for ProofFault {}

// The secret one wrapper shares with the server it started.
#[derive(Clone)]
pub(crate) struct ProofSecret([u8; SECRET_BYTES]);

impl std::fmt::Debug for ProofSecret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ProofSecret(..)")
    }
}

impl ProofSecret {
    pub(crate) fn generate() -> Result<Self, ProofFault> {
        let mut bytes = [0; SECRET_BYTES];
        getrandom::fill(&mut bytes).map_err(ProofFault::NoRandomness)?;
        Ok(Self(bytes))
    }

    // Give `command` this secret as its standard input. The whole secret fits
    // in the pipe's buffer, so it is there before the process starts and the
    // process finds the end of its input after it.
    pub(crate) fn hand_to(&self, command: &mut Command) -> Result<(), ProofFault> {
        let reader = self.piped().map_err(ProofFault::NotHandedOver)?;
        command.env(SECRET_ON_STDIN_ENV, "1").stdin(reader);
        Ok(())
    }

    fn piped(&self) -> std::io::Result<PipeReader> {
        let (reader, mut writer) = std::io::pipe()?;
        writer.write_all(&self.0)?;
        Ok(reader)
    }

    // The secret this process was started with, if it was started with one. A
    // start that announced a secret and brought none is refused.
    pub(crate) fn received() -> Result<Option<Self>, ProofFault> {
        if std::env::var_os(SECRET_ON_STDIN_ENV).is_none() {
            return Ok(None);
        }
        Self::read_from(&mut std::io::stdin().lock()).map(Some)
    }

    fn read_from(input: &mut impl Read) -> Result<Self, ProofFault> {
        let mut bytes = [0; SECRET_BYTES];
        input
            .read_exact(&mut bytes)
            .map_err(ProofFault::NotReceived)?;
        Ok(Self(bytes))
    }

    pub(crate) fn prove(&self, nonce: &ProofNonce) -> hmac::Tag {
        hmac::sign(&self.key(), &nonce.0)
    }

    // Whether `proof` is this secret's answer to `nonce`, in constant time.
    pub(crate) fn proved_by(&self, nonce: &ProofNonce, proof: &[u8]) -> bool {
        hmac::verify(&self.key(), &nonce.0, proof).is_ok()
    }

    fn key(&self) -> hmac::Key {
        hmac::Key::new(hmac::HMAC_SHA256, &self.0)
    }
}

// One question, never asked twice.
pub(crate) struct ProofNonce([u8; NONCE_BYTES]);

impl ProofNonce {
    pub(crate) fn generate() -> Result<Self, ProofFault> {
        let mut bytes = [0; NONCE_BYTES];
        getrandom::fill(&mut bytes).map_err(ProofFault::NoRandomness)?;
        Ok(Self(bytes))
    }

    // The path and query that ask for this nonce's proof.
    pub(crate) fn question(&self) -> String {
        format!(
            "{PROOF_PATH}?{NONCE_QUERY}{}",
            URL_SAFE_NO_PAD.encode(self.0)
        )
    }

    // The nonce a query string asks about; nothing else may be in it.
    pub(crate) fn from_query(query: &str) -> Option<Self> {
        let text = query.strip_prefix(NONCE_QUERY)?;
        if text.len() != NONCE_TEXT_BYTES {
            return None;
        }
        let bytes = URL_SAFE_NO_PAD.decode(text).ok()?;
        Some(Self(bytes.try_into().ok()?))
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::{NONCE_QUERY, PROOF_PATH, ProofFault, ProofNonce, ProofSecret, URL_SAFE_NO_PAD};
    use base64::Engine as _;
    use std::process::Command;

    fn asked(nonce: &ProofNonce) -> ProofNonce {
        let question = nonce.question();
        let (path, query) = question.split_once('?').expect("a query");
        assert_eq!(path, PROOF_PATH);
        ProofNonce::from_query(query).expect("the nonce that was sent")
    }

    #[test]
    fn a_proof_holds_for_its_own_secret_and_nonce_alone() {
        let secret = ProofSecret::generate().unwrap();
        let nonce = ProofNonce::generate().unwrap();
        let proof = secret.prove(&asked(&nonce));
        assert!(secret.proved_by(&nonce, proof.as_ref()));

        let another = ProofNonce::generate().unwrap();
        assert!(!secret.proved_by(&another, proof.as_ref()), "replayed");
        let stranger = ProofSecret::generate().unwrap();
        assert!(!secret.proved_by(&nonce, stranger.prove(&nonce).as_ref()));
        assert!(!secret.proved_by(&nonce, &proof.as_ref()[..31]));
        assert!(!secret.proved_by(&nonce, b""));
    }

    #[test]
    fn the_secret_arrives_through_the_pipe_whole_and_a_short_one_is_refused() {
        let secret = ProofSecret::generate().unwrap();
        let received = ProofSecret::read_from(&mut secret.piped().unwrap()).unwrap();
        let nonce = ProofNonce::generate().unwrap();
        assert!(secret.proved_by(&nonce, received.prove(&nonce).as_ref()));

        assert!(matches!(
            ProofSecret::read_from(&mut &secret.0[..31]),
            Err(ProofFault::NotReceived(_))
        ));
    }

    #[test]
    fn a_query_that_is_not_one_nonce_is_no_question() {
        let text = URL_SAFE_NO_PAD.encode([7; 32]);
        assert!(ProofNonce::from_query(&format!("{NONCE_QUERY}{text}")).is_some());
        for query in [
            String::new(),
            NONCE_QUERY.to_string(),
            text.clone(),
            format!("{NONCE_QUERY}{text}&more=1"),
            format!("{NONCE_QUERY}{}", &text[1..]),
            format!("{NONCE_QUERY}{}", "!".repeat(text.len())),
        ] {
            assert!(ProofNonce::from_query(&query).is_none(), "{query}");
        }
    }

    #[test]
    fn the_secret_is_in_neither_the_arguments_nor_the_environment() {
        let secret = ProofSecret::generate().unwrap();
        let mut command = Command::new("weaver");
        secret.hand_to(&mut command).unwrap();
        assert_kept_out(&secret, &command);
        assert_eq!(format!("{secret:?}"), "ProofSecret(..)");
    }

    // Fails when any argument or variable of `command` holds the secret, as
    // it is or written out.
    pub(crate) fn assert_kept_out(secret: &ProofSecret, command: &Command) {
        let hex: String = secret.0.iter().map(|byte| format!("{byte:02x}")).collect();
        let forms = [
            secret.0.to_vec(),
            hex.to_uppercase().into_bytes(),
            hex.into_bytes(),
            URL_SAFE_NO_PAD.encode(secret.0).into_bytes(),
            base64::engine::general_purpose::STANDARD_NO_PAD
                .encode(secret.0)
                .into_bytes(),
        ];
        let places = command.get_args().chain(
            command
                .get_envs()
                .flat_map(|(name, value)| [Some(name), value])
                .flatten(),
        );
        for place in places {
            let place = place.as_encoded_bytes();
            for form in &forms {
                assert!(!place.windows(form.len()).any(|part| part == form));
            }
        }
    }
}
