// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! One reseed pass or one checkpoint of a router that is not being driven,
//! for tests that measure or set up what lies between two of them. Each runs
//! the driver's own functions; only the wait between them is the test's.

use super::*;

#[derive(Debug)]
pub(crate) enum Seed {
    Ready,
    Waiting(Instant),
    Imported { added: usize },
}

/// A reseed pass if one is due, asking the sources in the operator's order.
pub(crate) async fn seed(
    active: &mut Active<'_>,
    env: &impl Env,
    signers: &[Signer],
) -> Result<Seed> {
    check(&active.caps, active.generation)?;
    let now_ms = tcp::wall(env)?;
    active.directory.expire(now_ms);
    if !active.seed_due(env.now(), false) {
        return Ok(match active.retry.at {
            Some(at)
                if !active.retry.complete || !active.directory.has_current_direct_floodfill() =>
            {
                Seed::Waiting(at)
            }
            _ => Seed::Ready,
        });
    }
    let sources = active.owner.port.sources();
    let fetched = active
        .fetch_seed(now_ms, Arc::new(signers.to_vec()), sources)
        .await;
    let (added, _) = active.import_seed(env, fetched)?;
    Ok(Seed::Imported { added })
}

/// The maintenance due now, with its checkpoint written to the end.
pub(crate) async fn checkpoint(active: &mut Active<'_>, env: &impl Env) -> Result<()> {
    check(&active.caps, active.generation)?;
    let mut save = None;
    active.service_maintenance(env, env.now(), false, &mut save, |_| {});
    if let Some(mut batch) = save {
        batch.finish(&mut active.run, &mut active.directory).await;
    }
    Ok(())
}
