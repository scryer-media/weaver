// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::Arc;

use tokio::sync::{Semaphore, mpsc};

use crate::places::{MAX_RUNNING, MAX_WAITING, Places, Taken};

#[derive(Debug, PartialEq, Eq)]
enum Told {
    Began(usize),
    Ended(usize),
    Cancelled(usize),
}

// Runs that say when they begin and end, each held until the test lets one go
// or the places are stopped.
struct Held {
    places: Arc<Places>,
    gate: Arc<Semaphore>,
    tell: mpsc::UnboundedSender<Told>,
    told: mpsc::UnboundedReceiver<Told>,
}

impl Held {
    fn new() -> Self {
        let (tell, told) = mpsc::unbounded_channel();
        Self {
            places: Arc::default(),
            gate: Arc::new(Semaphore::new(0)),
            tell,
            told,
        }
    }

    fn take(&self, run: usize) -> Taken {
        let (gate, tell) = (self.gate.clone(), self.tell.clone());
        self.places.take(move |mut stopped| async move {
            tell.send(Told::Began(run)).unwrap();
            let last = tokio::select! {
                let_go = gate.acquire() => {
                    let_go.unwrap().forget();
                    Told::Ended(run)
                }
                _ = stopped.wait_for(|stop| *stop) => Told::Cancelled(run),
            };
            tell.send(last).unwrap();
        })
    }

    // Fills every place and every wait, and hears each run that has a place
    // begin.
    async fn fill(&mut self) {
        for run in 0..MAX_RUNNING + MAX_WAITING {
            assert_eq!(self.take(run), Taken::Accepted, "{run}");
        }
        for _ in 0..MAX_RUNNING {
            assert!(matches!(self.told.recv().await, Some(Told::Began(run)) if run < MAX_RUNNING));
        }
    }
}

#[tokio::test]
async fn a_few_run_at_once_and_a_bounded_number_wait() {
    let mut held = Held::new();
    held.fill().await;
    assert_eq!(held.take(100), Taken::Full);

    // One that ends lets one more in, and only one.
    held.gate.add_permits(1);
    assert!(matches!(held.told.recv().await, Some(Told::Ended(_))));
    assert_eq!(held.told.recv().await, Some(Told::Began(MAX_RUNNING)));
    assert!(held.told.try_recv().is_err());
    assert_eq!(held.take(101), Taken::Accepted);
    assert_eq!(held.take(102), Taken::Full);

    // All that were taken on run in the end.
    held.gate.add_permits(MAX_RUNNING + MAX_WAITING);
    let mut ended = 1;
    while ended < MAX_RUNNING + MAX_WAITING + 1 {
        if let Some(Told::Ended(_)) = held.told.recv().await {
            ended += 1;
        }
    }
}

#[tokio::test]
async fn a_stop_cancels_what_runs_and_drops_what_waits() {
    let mut held = Held::new();
    held.fill().await;
    held.places.stop().await;
    let mut cancelled = Vec::new();
    while let Ok(told) = held.told.try_recv() {
        match told {
            Told::Cancelled(run) => cancelled.push(run),
            Told::Began(_) | Told::Ended(_) => panic!("{told:?}"),
        }
    }
    cancelled.sort_unstable();
    assert_eq!(cancelled, [0, 1, 2, 3]);
    assert_eq!(held.take(100), Taken::Stopped);
}
