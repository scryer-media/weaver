// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::BTreeMap;
use std::fmt;

use serde::{Deserialize, Serialize};

use crate::StateError;

// The form written. Version 1 kept the stop as its sentence and the files
// alone, and is still read.
const VERSION: u8 = 2;

// The round of samples whose projection took a post below its line.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Sampled {
    pub missed: u64,
    pub asked: u64,
}

// Why the feed gave a post up. Its sentence is made where it is shown.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum FeedStop {
    // The share of the post's sampled first articles that is gone.
    FirstArticles {
        missing: u64,
        total: u64,
    },
    // The post's health, in thousandths, against the least its recovery can
    // make whole, and the round that projected it when one did.
    Health {
        health: u32,
        critical: u32,
        sampled: Option<Sampled>,
    },
    // One read back from a version 1 verdict, which kept its sentence alone.
    Recorded {
        reason: String,
    },
}

impl fmt::Display for FeedStop {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::FirstArticles { missing, total } => write!(
                f,
                "aborted: {missing} of {total} first articles are missing, the post cannot complete"
            ),
            Self::Health {
                health,
                critical,
                sampled,
            } => {
                if let Some(Sampled { missed, asked }) = sampled {
                    write!(f, "health probe: {missed} of {asked} samples missing; ")?;
                }
                write!(
                    f,
                    "health {:.1}% below critical {:.1}%",
                    f64::from(*health) / 10.0,
                    f64::from(*critical) / 10.0
                )
            }
            Self::Recorded { reason } => f.write_str(reason),
        }
    }
}

// Some of a file's articles, by ordinal: each run of them from its first to
// its last. A file abandoned with articles queued in order is one run.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "Vec<(u32, u32)>", into = "Vec<(u32, u32)>")]
pub struct Ordinals(BTreeMap<u32, u32>);

impl Ordinals {
    pub fn insert(&mut self, ordinal: u32) {
        let (mut first, mut last) = (ordinal, ordinal);
        if let Some((&from, &to)) = self.0.range(..=ordinal).next_back() {
            if to >= ordinal {
                return;
            }
            if to.checked_add(1) == Some(ordinal) {
                first = from;
            }
        }
        if let Some(to) = ordinal.checked_add(1).and_then(|next| self.0.remove(&next)) {
            last = to;
        }
        self.0.insert(first, last);
    }

    pub fn contains(&self, ordinal: u32) -> bool {
        self.0
            .range(..=ordinal)
            .next_back()
            .is_some_and(|(_, to)| *to >= ordinal)
    }
}

impl From<Ordinals> for Vec<(u32, u32)> {
    fn from(ordinals: Ordinals) -> Self {
        ordinals.0.into_iter().collect()
    }
}

// Runs that are not each in order, and past the one before, are not a set
// this wrote.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Disordered;

impl fmt::Display for Disordered {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("article runs out of order")
    }
}

impl TryFrom<Vec<(u32, u32)>> for Ordinals {
    type Error = Disordered;

    fn try_from(runs: Vec<(u32, u32)>) -> Result<Self, Disordered> {
        let ordered = runs.iter().all(|(first, last)| first <= last)
            && runs.windows(2).all(|pair| pair[0].1 < pair[1].0);
        if ordered {
            Ok(Self(runs.into_iter().collect()))
        } else {
            Err(Disordered)
        }
    }
}

// Server feed policy, persisted with the checkpoint refusals it caused.
// File indices refer to this active job's immutable NZB file list.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FeedVerdict {
    pub stop: FeedStop,
    // Each file no longer asked for, with the articles of it the feed
    // stopped asking for: nothing said of them that they are gone.
    abandoned: BTreeMap<u32, Ordinals>,
}

#[derive(Serialize)]
struct Written<'a> {
    version: u8,
    stop: &'a FeedStop,
    abandoned: &'a BTreeMap<u32, Ordinals>,
}

#[derive(Deserialize)]
struct Versioned {
    version: u8,
}

#[derive(Deserialize)]
struct ReadV1 {
    reason: String,
    abandoned_files: Vec<u32>,
}

#[derive(Deserialize)]
struct ReadV2 {
    stop: FeedStop,
    abandoned: BTreeMap<u32, Ordinals>,
}

impl FeedVerdict {
    pub fn new(stop: FeedStop) -> Self {
        Self {
            stop,
            abandoned: BTreeMap::new(),
        }
    }

    pub fn abandon_file(&mut self, file: u32) {
        self.abandoned.entry(file).or_default();
    }

    pub fn abandon_article(&mut self, file: u32, ordinal: u32) {
        self.abandoned.entry(file).or_default().insert(ordinal);
    }

    pub fn abandoned_files(&self) -> impl Iterator<Item = u32> + '_ {
        self.abandoned.keys().copied()
    }

    pub fn abandons_file(&self, file: u32) -> bool {
        self.abandoned.contains_key(&file)
    }

    pub fn abandoned_article(&self, file: u32, ordinal: u32) -> bool {
        self.abandoned
            .get(&file)
            .is_some_and(|articles| articles.contains(ordinal))
    }

    pub fn encode(&self) -> Result<String, StateError> {
        serde_json::to_string(&Written {
            version: VERSION,
            stop: &self.stop,
            abandoned: &self.abandoned,
        })
        .map_err(|error| {
            StateError::Database(format!("feed verdict could not be encoded: {error}"))
        })
    }

    pub fn decode(value: &str) -> Result<Self, StateError> {
        let unreadable = |error: serde_json::Error| {
            StateError::Database(format!("feed verdict could not be decoded: {error}"))
        };
        let Versioned { version } = serde_json::from_str(value).map_err(unreadable)?;
        match version {
            1 => {
                let ReadV1 {
                    reason,
                    abandoned_files,
                } = serde_json::from_str(value).map_err(unreadable)?;
                Ok(Self {
                    stop: FeedStop::Recorded { reason },
                    // Which of a file's articles it abandoned was not kept.
                    abandoned: abandoned_files
                        .into_iter()
                        .map(|file| (file, Ordinals::default()))
                        .collect(),
                })
            }
            VERSION => {
                let ReadV2 { stop, abandoned } = serde_json::from_str(value).map_err(unreadable)?;
                Ok(Self { stop, abandoned })
            }
            _ => Err(StateError::Database(format!(
                "unsupported feed verdict version {version}"
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn health(sampled: Option<Sampled>) -> FeedStop {
        FeedStop::Health {
            health: 762,
            critical: 850,
            sampled,
        }
    }

    // The sentences a job's error and its history row carry.
    #[test]
    fn a_stop_reads_as_it_always_did() {
        assert_eq!(
            FeedStop::FirstArticles {
                missing: 10,
                total: 12
            }
            .to_string(),
            "aborted: 10 of 12 first articles are missing, the post cannot complete"
        );
        assert_eq!(
            health(None).to_string(),
            "health 76.2% below critical 85.0%"
        );
        assert_eq!(
            health(Some(Sampled {
                missed: 9,
                asked: 10
            }))
            .to_string(),
            "health probe: 9 of 10 samples missing; health 76.2% below critical 85.0%"
        );
    }

    #[test]
    fn a_verdict_is_read_back_as_it_was_written() {
        let stops = [
            FeedStop::FirstArticles {
                missing: 10,
                total: 12,
            },
            health(None),
            health(Some(Sampled {
                missed: 9,
                asked: 10,
            })),
        ];
        for stop in stops {
            let mut verdict = FeedVerdict::new(stop);
            verdict.abandon_file(3);
            for ordinal in [7, 2, 3, 5, 4, 3, u32::MAX] {
                verdict.abandon_article(1, ordinal);
            }
            let written = verdict.encode().unwrap();
            let read = FeedVerdict::decode(&written).unwrap();
            assert_eq!(read, verdict, "{written}");
            assert_eq!(read.abandoned_files().collect::<Vec<_>>(), [1, 3]);
            let held: Vec<u32> = (0..9)
                .filter(|ordinal| read.abandoned_article(1, *ordinal))
                .collect();
            assert_eq!(held, [2, 3, 4, 5, 7]);
            assert!(read.abandoned_article(1, u32::MAX));
            assert!(read.abandons_file(3) && !read.abandoned_article(3, 0));
            assert!(written.contains(r#""1":[[2,5],[7,7],"#), "{written}");
        }
    }

    #[test]
    fn a_version_1_verdict_keeps_its_sentence_and_its_files() {
        let read = FeedVerdict::decode(
            r#"{"version":1,"reason":"health 76.2% below critical 85.0%","abandoned_files":[0,4]}"#,
        )
        .unwrap();
        assert_eq!(read.stop.to_string(), "health 76.2% below critical 85.0%");
        assert_eq!(read.abandoned_files().collect::<Vec<_>>(), [0, 4]);
        assert!(!read.abandoned_article(0, 0));
        // Written from then on in the present form.
        let again = FeedVerdict::decode(&read.encode().unwrap()).unwrap();
        assert_eq!(again, read);
    }

    #[test]
    fn a_verdict_this_does_not_know_is_an_error() {
        for value in [
            "",
            "null",
            "{}",
            r#"{"version":3,"stop":{"kind":"health"}}"#,
            r#"{"version":1,"abandoned_files":[0]}"#,
            r#"{"version":2,"stop":{"kind":"weather"},"abandoned":{}}"#,
            r#"{"version":2,"stop":{"kind":"recorded","reason":""},"abandoned":{"0":[[5,2]]}}"#,
            r#"{"version":2,"stop":{"kind":"recorded","reason":""},"abandoned":{"0":[[1,4],[3,6]]}}"#,
        ] {
            assert!(FeedVerdict::decode(value).is_err(), "{value}");
        }
    }
}
