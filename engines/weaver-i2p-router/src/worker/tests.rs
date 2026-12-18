// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

const IN_FLIGHT: usize = BACKLOG + DEFAULT_THREADS as usize;

#[test]
fn shutdown_drains_reserved_work_and_releases_waiters() {
    let queue = Arc::new(Queue::default());
    let workers = Workers {
        queue: queue.clone(),
        admission: Arc::new(Semaphore::new(IN_FLIGHT)),
        budget: Budget::new(64).unwrap(),
    };
    let (tx, rx) = mpsc::channel();
    for n in 0..IN_FLIGHT {
        let tx = tx.clone();
        queue.push(Box::new(move || tx.send(n).unwrap()));
    }
    drop(tx);
    drop(workers);
    while let Some(job) = queue.next() {
        job();
    }
    assert!(rx.into_iter().eq(0..IN_FLIGHT));
}

#[tokio::test]
async fn cancellation_retains_admission_and_scratch_until_the_worker_releases_them() {
    for threads in [1, DEFAULT_THREADS, MAX_THREADS] {
        check_admission(threads).await;
    }
}

async fn check_admission(threads: u8) {
    let budget = Budget::new(64).unwrap();
    let workers = Workers::with_threads(budget.clone(), threads).unwrap();
    let threads = usize::from(threads);
    let in_flight = threads + BACKLOG;
    let generation = Generation(9);
    let used = || budget.snapshot().get(Class::Control).used;

    // Cancel each caller after its work starts. The thread gates keep
    // the pool in this exact state until the assertions finish.
    let mut gates = Vec::new();
    for _ in 0..threads {
        let (started, entered) = oneshot::channel();
        let (release, gate) = mpsc::channel::<()>();
        gates.push(release);
        let mut running = Box::pin(workers.run(generation, 1, move || {
            let _ = started.send(());
            let _ = gate.recv();
        }));
        assert!(futures::poll!(&mut running).is_pending());
        entered.await.unwrap();
        drop(running);
    }
    assert_eq!(used(), threads);

    // A queued, cancelled job still owns its slot but must skip its work.
    let (called, skipped) = oneshot::channel();
    let mut cancelled = Box::pin(workers.run(generation, 1, move || called.send(())));
    assert!(futures::poll!(&mut cancelled).is_pending());
    drop(cancelled);
    let mut queued = Vec::new();
    for id in threads + 1..in_flight {
        let mut job = Box::pin(workers.run(generation, 1, move || id));
        assert!(futures::poll!(&mut job).is_pending());
        queued.push((id, job));
    }
    assert_eq!(used(), in_flight);
    assert!(matches!(
        workers.run(generation, 1, || ()).await,
        Err(Error::Busy)
    ));
    assert_eq!(used(), in_flight);
    let mut waiting = Box::pin(workers.run_wait(generation, 1, || 42));
    assert!(futures::poll!(&mut waiting).is_pending());
    assert_eq!(used(), in_flight + 1);

    drop(gates);
    let done = waiting.await.unwrap();
    assert_eq!(done.generation, generation);
    assert_eq!(done.value, 42);
    assert!(skipped.await.is_err());
    for (id, job) in queued {
        assert_eq!(job.await.unwrap().value, id);
    }
    // The cancelled running jobs have no results to await.
    let _idle = workers
        .admission
        .acquire_many(in_flight as u32)
        .await
        .unwrap();
    assert_eq!(used(), 0);
}

#[tokio::test]
async fn a_job_can_release_its_own_control_bytes_under_pressure() {
    use crate::budget::WORKER_SCRATCH;

    let budget = Budget::configured(64).unwrap();
    let workers = Workers {
        queue: Arc::default(),
        admission: Arc::new(Semaphore::new(IN_FLIGHT)),
        budget: budget.clone(),
    };
    let class = Class::Control;
    let checkpoint = budget
        .checkpoint(crate::recovery::CHECKPOINT_BYTES)
        .unwrap();
    let general = budget.general_limit(class);
    let packets = budget.charge(class, general).unwrap();
    let reseed = budget
        .reseed(class, crate::bootstrap::CONTROL_BYTES)
        .unwrap();
    // A larger job cannot consume protected bytes or block a sealing job.
    let mut large = Box::pin(workers.run_wait(Generation(1), WORKER_SCRATCH + 1, || ()));
    assert!(futures::poll!(&mut large).is_pending());
    assert_eq!(workers.admission.available_permits(), IN_FLIGHT);
    let mut seal = Box::pin(workers.run_wait(Generation(1), WORKER_SCRATCH, move || {
        drop(packets);
    }));
    assert!(futures::poll!(&mut seal).is_pending());
    assert_eq!(budget.snapshot().get(class).used, budget.limit(class));
    assert_eq!(workers.admission.available_permits(), IN_FLIGHT - 1);
    let job = workers
        .queue
        .state
        .lock()
        .unwrap()
        .jobs
        .pop_front()
        .unwrap();
    job();
    seal.await.unwrap();
    drop((large, reseed, checkpoint));
    assert_eq!(budget.used(class), 0);
    assert_eq!(budget.snapshot().get(class).refusals, 0);
    assert_eq!(workers.admission.available_permits(), IN_FLIGHT);
}

#[tokio::test]
async fn a_refused_charge_does_not_leak_admission() {
    let budget = Budget::new(64).unwrap();
    let workers = Workers::new(budget.clone()).unwrap();
    let too_large = budget.snapshot().get(Class::Control).limit + 1;
    assert!(matches!(
        workers.run(Generation(2), too_large, || ()).await,
        Err(Error::Budget(_))
    ));
    assert_eq!(workers.admission.available_permits(), IN_FLIGHT);
}
