// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Binding over many sets: each member is matched only against the sets
// that describe a file like it, and a set is bound again only when what it
// binds may change.

use super::*;

// Everything binding decides, per set in order and per member.
pub(super) fn decided(job: &Job<Par2>, members: &[MemberId]) -> String {
    let mut out = String::new();
    for key in job.object.ordered() {
        let state = &job.object.sets[key];
        out.push_str(&format!(
            "{key:?} {:?} {:?} {:?}\n",
            state.members(),
            state.unnamed(),
            state.last
        ));
    }
    for member in members {
        // A posting removed has no record to say.
        let Some(record) = job.namespace.get(*member) else {
            out.push_str(&format!("{member:?} removed\n"));
            continue;
        };
        out.push_str(&format!(
            "{member:?} {} {:?} {} {:?}\n",
            record.name,
            record.length,
            job.object.covers(*member),
            job.object.lengths.get(member)
        ));
    }
    let mut rulings = Vec::new();
    job.object.sets(&mut rulings);
    out.push_str(&format!("{rulings:?}\n"));
    out
}

// Everything binding keeps beside what it decides: each set's verdict, the
// sets covering each member and those still to be said again, the unmatched
// members, the lengths, the sets binding and holding members, the members
// given up and whether a binding is due; and every record of the namespace.
pub(super) fn kept(job: &Job<Par2>) -> String {
    let object = &job.object;
    let mut out = String::new();
    for key in object.ordered() {
        out.push_str(&format!("{key:?} {:?}\n", object.sets[key].concluded()));
    }
    out.push_str(&format!(
        "{:?}\n{:?}\n{:?}\n{:?}\n{:?}\n{:?}\n{:?}\n{}\n",
        object.covered.by,
        object.covered.unfed,
        object.unmatched,
        object.lengths,
        object.binding,
        object.holding,
        object.given_up,
        object.bind_due(),
    ));
    for record in job.namespace.records() {
        out.push_str(&format!("{record:?}\n"));
    }
    out
}

// The members the object covers, and how often coverage changed.
pub(super) fn coverage(object: &Par2) -> (Vec<MemberId>, u64) {
    let mut members = Vec::new();
    object.covered_members(&mut members);
    (members, object.coverage_version())
}

// A job taken through steps, bound after each: it says coverage changed
// whenever what it covers did.
pub(super) struct Steps {
    pub(super) job: Job<Par2>,
    pub(super) members: Vec<MemberId>,
    covered: Option<(Vec<MemberId>, u64)>,
}

impl Steps {
    pub(super) fn new(files: &[(String, Vec<u8>)]) -> Self {
        Self {
            job: job(files),
            members: Vec::new(),
            covered: None,
        }
    }

    pub(super) fn each(&mut self, mut step: impl FnMut(&mut Job<Par2>) -> Option<MemberId>) {
        self.members.extend(step(&mut self.job));
    }

    pub(super) fn bind(&mut self, step: &str) {
        bind(&mut self.job);
        let now = coverage(&self.job.object);
        if let Some((members, version)) = &self.covered
            && *members != now.0
        {
            assert_ne!(*version, now.1, "{step}: coverage version");
        }
        self.covered = Some(now);
    }

    pub(super) fn repair(&mut self, step: &str) {
        self.job
            .object
            .repair(&mut self.job.store, weaver_graph::Budget::default());
        self.bind(step);
    }

    pub(super) fn restore(&mut self) {
        let facts = self.job.object.facts();
        self.job.object = crate::par2::facts::par2(&facts).unwrap();
        // A restored object is a new one: its versions start again.
        self.covered = None;
    }
}

// Six sets whose names overlap and dispute: two describe `shared.bin`
// with different bytes, one describes it in capitals, two describe files
// whose names differ only in case, and one describes `a.bin`'s bytes under
// a name of its own. Members come under described names, swapped
// names, obfuscated names, with a damaged front, and in halves; the job
// binds, repairs and restores between them.
#[test]
fn binding_over_disputed_sets_covers_what_they_describe() {
    let a = payload(201, 3000);
    let shared_a = payload(202, 2500);
    let shared_b = payload(203, 2500);
    let shared_c = payload(204, 2600);
    let b = payload(205, 1800);
    let c = payload(206, 2200);
    let dup = payload(207, 1500);
    let dup_upper = payload(208, 1500);
    let unmatched = payload(209, 2200);
    let mut files = par2_set(
        "alpha",
        &[("shared.bin", &shared_a), ("a.bin", &a)],
        BLOCK,
        4,
        1,
    );
    files.extend(par2_set(
        "beta",
        &[("shared.bin", &shared_b), ("b.bin", &b)],
        BLOCK,
        4,
        1,
    ));
    files.extend(par2_set(
        "gamma",
        &[("SHARED.BIN", &shared_c), ("c.bin", &c)],
        BLOCK,
        8,
        1,
    ));
    files.extend(par2_set("delta", &[("dup.bin", &dup)], BLOCK, 2, 1));
    files.extend(par2_set("zeta", &[("Dup.Bin", &dup_upper)], BLOCK, 2, 1));
    files.extend(par2_set("epsilon", &[("e.bin", &a)], BLOCK, 2, 1));
    let mut steps = Steps::new(&files);
    assert_eq!(steps.job.object.sets.len(), 6);
    steps.bind("no members");

    // `shared.bin` posted with beta's bytes: content in beta outranks the
    // name alpha gives first. Alpha's bytes under gamma's capitals.
    steps.each(|job| Some(job.member("shared.bin", &shared_b)));
    steps.each(|job| Some(job.member("Shared.Bin", &shared_a)));
    steps.bind("shared names");

    // `a.bin`'s bytes answer in alpha and epsilon: alpha's. A name only
    // epsilon describes, with other bytes and no front yet.
    steps.each(|job| Some(job.member("posted-a.dat", &a)));
    steps.each(|job| {
        let member = job.namespace.announce("e.bin", Some(a.len() as u64));
        Some(member)
    });
    steps.bind("one file, two sets");

    // Zeta's bytes under delta's name, and a member in capitals that
    // answers to both names folded, with neither set's bytes.
    steps.each(|job| Some(job.member("dup.bin", &dup_upper)));
    steps.each(|job| Some(job.member("DUP.BIN", &payload(210, 1500))));
    steps.bind("case-variant names");

    // A member in halves, under an obfuscated name: unbound until its
    // front arrives, then bound by it.
    steps.each(|job| {
        let member = job.namespace.announce("x7f3.dat", Some(b.len() as u64));
        job.arrive(member, 0, &b[..900], Provenance::Fresh);
        job.store.members.insert(member, b.clone());
        Some(member)
    });
    steps.bind("a front in halves");
    let half = *steps.members.last().unwrap();
    steps.each(|job| {
        job.arrive(half, 900, &b[900..], Provenance::Fresh);
        None
    });
    steps.bind("the rest of it");

    // `c.bin` with its front damaged under an obfuscated name, and a
    // complete member of its length that is no file: both unnamed, both
    // possibly gamma's `c.bin`, until the repair reads them.
    steps.each(|job| Some(damaged_member(job, "q9.dat", &c, 100).0));
    steps.each(|job| Some(job.member("sample.dat", &unmatched)));
    steps.bind("unnamed members");
    let [shared, _, posted_a, _, dup_named, _, halves, damaged, _] = steps.members[..] else {
        panic!("members");
    };
    let object = &steps.job.object;
    for member in [shared, posted_a, dup_named, halves] {
        assert!(object.covers(member), "{member:?}");
    }
    assert!(!object.covers(damaged));
    assert!(
        object
            .sets
            .values()
            .any(|state| !state.unnamed().is_empty())
    );
    steps.repair("repaired");
    assert!(steps.job.object.covers(damaged));
    steps.bind("bound again");

    steps.restore();
    steps.bind("restored");
    steps.repair("repaired after restore");
    steps.bind("bound again after restore");
}

// One set describing what was posted and sets beside it describing files
// nothing was posted as: the first binding binds every set once; a binding
// with nothing new matches each member against the one set that describes
// it and binds that set alone, however many sets there are.
#[test]
fn binding_checks_grow_with_the_sets_that_describe_a_member() {
    let posted: Vec<(String, Vec<u8>)> = (0..3)
        .map(|at| (format!("part{at}.bin"), payload(300 + at, 1200)))
        .collect();
    let described: Vec<(&str, &[u8])> = posted
        .iter()
        .map(|(name, bytes)| (name.as_str(), bytes.as_slice()))
        .collect();
    for count in [2u64, 4, 8, 16] {
        let mut files = par2_set("real", &described, BLOCK, 1, 1);
        for other in 0..count - 1 {
            let bytes = payload(400 + other, 700);
            let name = format!("other{other}.bin");
            files.extend(par2_set(
                &format!("other{other}"),
                &[(&name, &bytes)],
                BLOCK,
                1,
                1,
            ));
        }
        let mut job = job(&files);
        assert_eq!(job.object.sets.len() as u64, count);
        for (name, bytes) in &posted {
            job.member(name, bytes);
        }
        job.member("release.nfo", &payload(500, 333));
        let mut passes = Vec::new();
        for _ in 0..3 {
            let (checks, binds) = (job.object.set_checks, job.object.set_binds);
            bind(&mut job);
            passes.push((job.object.set_checks - checks, job.object.set_binds - binds));
        }
        let real = job.object.ordered()[0];
        assert_eq!(job.object.sets[&real].members().len(), 3);
        // The first binding matches each posted part against its set and
        // binds every set once: the new ones are all to be bound.
        assert_eq!(passes[0], (3, count as usize), "{count} sets");
        // After it, nothing. A bind with nothing new visits no posting, so
        // it matches no member against a set, and binds no set again.
        for pass in &passes[1..] {
            assert_eq!(*pass, (0, 0), "{count} sets");
        }
    }
}
