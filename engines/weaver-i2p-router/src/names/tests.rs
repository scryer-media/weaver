// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use weaver_i2p_proto::record::SigningKey;

const THEBLAND: &str = concat!(
    "gzBtMSRcMD6b36PmPCQWZhh30fYm2Ww2r4tRSref4N2T4~cnXK3DjJOuJwao2jRK4bZwX2Rkyjw849xrFMqaR3SdPe3-K61B",
    "~Kr9Uo1KLdm3~oahOWFmCaIlipPs-i3jdTT~721YUcYB09n4PGrDq5KZSOOBlLZKulJficO58QRUlDpva4OCCRrX9EUCoAav",
    "OciKpvKtnGwl6AiPFu8WnmEeGQ861vjdirjfkHWNp3gj9IjGuxJNcgyHi51BWYZM6il~LJTcbA4zuZn~qudHIx9uzUtO-t08",
    "yzSRrmfVwVVVru6-~BBX0ipADi9UGZjyB-PJEKKjizUPxSp2OCmiOlQ2iXpKs2j8yfjHJbn-eWKpIh4jfpNigy6AbDfzFivk",
    "vm8lt8CleYf-p3~SHdqIL0iEaacxi5BAU4Baj5yS818kPQP4hEEMMtq4WnKjl4IW64swXSg1wlVBTiKDJzzQGK20jySBuPxh",
    "Ebd6sfAeirzn585g5EqeV8DLqsMfe5pZBQAEAAEAAA==",
);

const SUBDOMAINS: [&str; 2] = [
    concat!(
        "tracker.crypthost.i2p=trpQW0FUpHOYshwhmf7OPQr4Pyqz8Sfgm85Fz5AzeE-BqLZPvJSQwRWEPG3v4oTfVrhvRwtUU3",
        "vtzgtK4RgozFwS-IyyFRie7gI6tyLIJ9OR2EegO9xDlz6leuXwJ6GgZJwUTLD0ahXjmVYhKpY~iMDAXMe7rWTylKNA3MdfPN",
        "HrpdJE0lekgZMhErWar19Xwz93RtNx1iWgHAG2WaMov-591nLQbvLlZOkFj47dkftQ8jTI2gobG6vlwg7uQVe93K4JCGbb8r",
        "hQyG6vV9YMJKoDFa5X7KcLqWulwqqN3hiWYjKNZ~0pGjRfyD0n2Dkt~3YRcwCBg54uDrQ~ZyKnBU4ZuiXzMpdER002N5pMqt",
        "2I5BoI~c2zkjoK8m-hzFqHLqkyCzTetmEg-TBnkVleOqKrCFQVfLPwaTYL4S88r5Ks9QBnt1vwrWz6Ly7Xtg2hhPPJCc2tfw",
        "pzPxwj5zO9FEjTg-upVXtzzZFH13mAdP0ThNqxs9lpyv2iST6qUFvgAAAA#!action=addsubdomain#date=1500962119#",
        "olddest=hlNc7gscHvpk5BCTTPsz9cMpEvrp1rk1X258sPWuuHI6eY~ZHrfSiALWDrxp3aL~ORof3lL8UIHqMXn-0HPcvnDM",
        "Ivq2eXUMhE0vguv1Az1FbDFB2-RXpTpE1RN0nRnmeB-bWQfhVyMA5UwF~5d-BIqQDC28HmllccW6LnuW7wYzLrEmaEiqIh~f",
        "SyMaIYY8FyA~nUB5iTynwccKVcZG3~Ru2~AojU-CSha~OTGZVBmJX-jbKOICNhYLMBK2-UxScV92H4RhGaDJwHVio7VLWL8p",
        "~mlFbXoFamB1c2NBRewXMZS0qoHWXVEwfRY~BgHrCxcq57htHaPz7O~tteOAINbuh8MXAw6xcKNIplrFuaQvnM4a0LGQgsPW",
        "E76YOKOYE2QVSE9My6NL-ChG0075QrJXTwR22VWkuOOu1LnxIGiWQcNbmQ4KiI-qFv8TSGTIAcKVcXK2sK8mCKaP94okIbku",
        "xdouK6w5JZHQKcFSYANJlHlDmOs3Z9YfxAWeB6DUBQAEAAEAAA==#oldname=crypthost.i2p#oldsig=aaQ7lezFiLvK9g",
        "ZYkaakuCqIzelpRL7sHMlok7cZ3N0uu8Bsn8r8uQEpXEvdhFqVjbWNJn740UqiuSxdtLGWOQ==#sig=JP4J~XLKdoYWv4ok6",
        "WbXzVpSh9GXKQSqUQVYokJFBAELsMNtp2aCKg==",
    ),
    concat!(
        "paste.crypthost.i2p=DzzIFJUnCrgt-GYpkDGWRr8-65x5V753ScVbSGhZAY2rE0ftFuo3t3mrQEakJ9~ustHTj8lsu7pG",
        "K4EolsIDGTknawp41yrTYSFr18~7iTyRJ9SU3OlKZUw2BlorQEHIfFho~V2w~aF97XDfYeW6qOqLa~REsTjKMwTnf1KF9Z6e",
        "xNWGtcZ-GZePIxdK5w0wm12dbyJiuLWiamsorWuXLXAE7RCudZ1XuiF~RKoilOvWkEHmvwandk5ITLJx~cworAwBPZ0BrnkI",
        "5Y7g6nPwMZbMdbyIzYl9poq~a9OrQdokm5-EjPSw1fcV6b7sfKjI3HIXsi4tFKvKynOSY1OPNSQ47ZNHyXRUlDnfnvYJUhml",
        "nrfDhMTPD5FRjfebfgSiaWmmjET28m~d1FMzxekahvhleOeaiiWVPDH4gDXi81hN~S-1gQGcEqr1rjD5WY4R81~241u8wHHL",
        "22LU~s9dZ5SoK16-zdQ2LPrQy7SuxUUQVLcOrAlx4S1VPxN9QCG6BQAEAAcAAA==#!action=addsubdomain#date=15288",
        "91155#olddest=hlNc7gscHvpk5BCTTPsz9cMpEvrp1rk1X258sPWuuHI6eY~ZHrfSiALWDrxp3aL~ORof3lL8UIHqMXn-0H",
        "PcvnDMIvq2eXUMhE0vguv1Az1FbDFB2-RXpTpE1RN0nRnmeB-bWQfhVyMA5UwF~5d-BIqQDC28HmllccW6LnuW7wYzLrEmaE",
        "iqIh~fSyMaIYY8FyA~nUB5iTynwccKVcZG3~Ru2~AojU-CSha~OTGZVBmJX-jbKOICNhYLMBK2-UxScV92H4RhGaDJwHVio7",
        "VLWL8p~mlFbXoFamB1c2NBRewXMZS0qoHWXVEwfRY~BgHrCxcq57htHaPz7O~tteOAINbuh8MXAw6xcKNIplrFuaQvnM4a0L",
        "GQgsPWE76YOKOYE2QVSE9My6NL-ChG0075QrJXTwR22VWkuOOu1LnxIGiWQcNbmQ4KiI-qFv8TSGTIAcKVcXK2sK8mCKaP94",
        "okIbkuxdouK6w5JZHQKcFSYANJlHlDmOs3Z9YfxAWeB6DUBQAEAAEAAA==#oldname=crypthost.i2p#oldsig=BXQ6EUXT",
        "JeqGj5COAKG5cIErQSEuXn8vHyTIn~NZQX1AmLtql6KoxqlQH3cI86fOLLnKEgCNkH4fIyFlyFIPfQ==#sig=CTfryB46ZlW",
        "7laHhBf3HufB9BbMEgGpxJGiN~qGkJCPshMW0g7LI5mOvcmfSU3rUfeybr3dbEr~7SJJxIUHaBQ==",
    ),
];

fn decode(text: &str) -> Vec<u8> {
    BASE64.decode(text).unwrap()
}

#[test]
fn a_p256_tracker_destination_is_refused_by_name_and_by_base64_host() {
    let wire = decode(THEBLAND);
    assert!(matches!(
        Destination::parse(&wire, MAX_DEST),
        Err(weaver_i2p_proto::record::Error::SigningType)
    ));
    assert_eq!(destination(&wire), Err(Error::Invalid));
    let budget = Budget::new(64).unwrap();
    let names = Names::new(&budget).unwrap();
    assert_eq!(
        names.resolve("tracker.thebland.i2p"),
        Err(Error::UnknownName)
    );
    assert_eq!(
        names.resolve(&format!("{THEBLAND}.i2p")),
        Err(Error::Invalid)
    );
    assert_eq!(names.resolve(THEBLAND), Err(Error::Invalid));
}

/// A signed addressbook line: `name=dest#!k=v#...`, keys in sorted order.
/// `sig` covers the line without itself.
fn entry(line: &str) -> (&str, Vec<(&str, &str)>) {
    let (head, props) = line.split_once("#!").unwrap();
    let props = props
        .split('#')
        .map(|p| p.split_once('=').unwrap())
        .collect();
    (head, props)
}

fn message(head: &str, props: &[(&str, &str)], omit: &[&str]) -> Vec<u8> {
    let kept: Vec<_> = props
        .iter()
        .filter(|(k, _)| !omit.contains(k))
        .map(|(k, v)| format!("{k}={v}"))
        .collect();
    format!("{head}#!{}", kept.join("#")).into_bytes()
}

#[test]
fn published_addressbook_signatures_verify_for_ed25519_and_dsa() {
    let mut kinds = Vec::new();
    for line in SUBDOMAINS {
        let (head, props) = entry(line);
        let prop = |key| props.iter().find(|(k, _)| *k == key).unwrap().1;
        let dest = decode(head.split_once('=').unwrap().1);
        let dest = Destination::parse(&dest, MAX_DEST).unwrap();
        let outer = message(head, &props, &["sig"]);
        let sig = decode(prop("sig"));
        dest.signing_key().verify(&outer, &sig).unwrap();
        let mut changed = outer.clone();
        changed[0] ^= 0x20;
        assert!(dest.signing_key().verify(&changed, &sig).is_err());
        kinds.push(match dest.signing_key() {
            SigningKey::Dsa(_) => "dsa",
            SigningKey::Ed25519(_) => "ed25519",
        });
    }
    assert_eq!(kinds, ["dsa", "ed25519"]);
}

#[test]
fn names_are_charged_as_accepted_and_given_back_as_they_leave() {
    let budget = Budget::new(64).unwrap();
    let mut names = Names::new(&budget).unwrap();
    assert_eq!(budget.used(Class::Directory), 0);
    for n in 0..100 {
        names
            .set(&format!("n{n}.i2p"), DestHash::new([n; 32]))
            .unwrap();
    }
    assert_eq!(budget.used(Class::Directory), 100 * NAME_BYTES);
    // A new target for a name it holds charges nothing more.
    names.set("n0.i2p", DestHash::new([7; 32])).unwrap();
    assert_eq!(budget.used(Class::Directory), 100 * NAME_BYTES);
    for n in 0..100 {
        assert!(names.remove(&format!("n{n}.i2p")).unwrap());
    }
    assert_eq!(budget.used(Class::Directory), 0);
    assert_eq!(names.entries.capacity(), 0);
}
