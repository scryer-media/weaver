// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use par2_rs::{Par2FileSet, apply_placement_plan, scan_placement};

use super::*;

// Post the 14.2 set at `level`.
fn post_set(level: Obfuscation) -> (Dir, Vec<(String, Vec<u8>)>, Harness, PostedJob) {
    let root = dir("tree");
    let staging = dir("staging");
    let files = make_set(&root.0);
    let plan = plan_job("set", &root.0, &[PathBuf::from("set")], settings(level)).unwrap();
    let harness = Harness::new(Script::default(), 3);
    let posted = run(&harness, &plan, &options(&staging.0))
        .outcome
        .expect("the job is posted");
    (root, files, harness, posted)
}

// Every file of the set, the PAR2 files' names among them, in the folder.
fn assert_set_in(out: &Path, files: &[(String, Vec<u8>)]) {
    for (name, data) in files {
        assert_eq!(&std::fs::read(out.join(name)).unwrap(), data, "{name}");
    }
}

// At every level the NZB names each file by its real name, and the set
// rebuilds from it byte for byte and verifies against its PAR2 set.
#[test]
fn every_obfuscation_level_rebuilds_byte_for_byte_from_its_nzb() {
    for level in [Obfuscation::None, Obfuscation::Names, Obfuscation::Full] {
        let (_root, files, harness, posted) = post_set(level);
        let out = dir("out");
        let state = harness.server.lock();
        rebuild(&posted.nzb, &state, &out.0, false);
        drop(state);
        place(&out.0, files.iter().map(|(name, _)| name.as_str()));
        assert_set_in(&out.0, &files);
        let outcome = Par2Repairer::new(Par2RepairerOptions::new(
            out.0.clone(),
            vec![out.0.join("set.par2")],
        ))
        .verify_or_repair()
        .unwrap();
        assert_eq!(outcome.status, Par2RepairStatus::Verified, "{level:?}");
    }
}

// Scenario 14.8, Names: a downloader that takes the names the articles
// carry ends with names that are not the files', and the PAR2 set, found
// by its content, gives each file its real name and folder back.
#[test]
fn names_obfuscation_regains_real_names_from_the_par2_set() {
    let (_root, files, harness, posted) = post_set(Obfuscation::Names);
    let out = dir("out");
    let state = harness.server.lock();
    let names = rebuild(&posted.nzb, &state, &out.0, true);
    drop(state);
    for (name, _) in &files {
        assert!(!out.0.join(name).exists(), "{name} is not named yet");
    }
    let real: HashSet<&str> = files.iter().map(|(name, _)| name.as_str()).collect();
    for name in &names {
        assert!(
            !real.contains(name.as_str()) && !name.contains('.'),
            "{name}"
        );
    }

    let par2: Vec<PathBuf> = names
        .iter()
        .map(|name| out.0.join(name))
        .filter(|path| std::fs::read(path).unwrap().starts_with(b"PAR2\0PKT"))
        .collect();
    assert_eq!(par2.len(), par2_names(&posted.nzb).len());
    let set = Par2FileSet::from_paths(&par2).unwrap();
    let placement = scan_placement(&out.0, &set).unwrap();
    assert_eq!(placement.renames.len(), files.len());
    for entry in &placement.renames {
        std::fs::create_dir_all(out.0.join(&entry.correct_name).parent().unwrap()).unwrap();
    }
    apply_placement_plan(&out.0, &placement).unwrap();
    assert_set_in(&out.0, &files);

    let outcome = Par2Repairer::new(Par2RepairerOptions::new(out.0.clone(), par2))
        .verify_or_repair()
        .unwrap();
    assert_eq!(outcome.status, Par2RepairStatus::Verified);
}

// Scenario 14.8, Full: no header and no yEnc line of any article the
// server holds carries a real name, and each NZB file's poster is the From
// of its first article.
#[test]
fn full_obfuscation_puts_no_real_name_in_any_stored_header_or_yenc_line() {
    let (_root, files, harness, posted) = post_set(Obfuscation::Full);
    let mut needles: Vec<String> = Vec::new();
    for (name, _) in &files {
        needles.push(name.clone());
        needles.push(name.rsplit('/').next().unwrap().to_owned());
    }
    needles.extend(par2_names(&posted.nzb));
    needles.push("set.vol".into());
    needles.push("set/".into());

    let state = harness.server.lock();
    assert!(!state.store.is_empty());
    for (id, (body, _)) in &state.store {
        let head = &state.heads[id];
        let mut searched = head.clone();
        for line in body.split(|&byte| byte == b'\n') {
            if line.starts_with(b"=y") {
                searched.extend_from_slice(line);
                searched.push(b'\n');
            }
        }
        for needle in &needles {
            assert!(
                !searched
                    .windows(needle.len())
                    .any(|window| window == needle.as_bytes()),
                "{needle:?} in {id}"
            );
        }
    }

    let nzb = parse_nzb(&posted.nzb).unwrap();
    let mut posters = HashSet::new();
    for file in &nzb.files {
        let first = &file.segments[0];
        let head = String::from_utf8_lossy(&state.heads[first.message_id()]).into_owned();
        let from = head
            .lines()
            .find_map(|line| line.strip_prefix("From: "))
            .expect("a From line");
        assert_eq!(file.poster, from);
        posters.insert(from.to_owned());
    }
    assert_eq!(posters.len(), nzb.files.len(), "a From per file");
}
