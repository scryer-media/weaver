// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Recovery objects. A PAR2 set, a PAR3 set, an SFV, or the recovery data an
// archive carries inside itself. One lives in a namespace and covers members
// beside it; it verifies them from evidence the namespace hands it as bytes
// pass, and repairs them by asking up for its recovery data.

use std::any::Any;
use std::collections::BTreeSet;
use std::sync::Arc;

use crate::engine::Budget;
use crate::member::{MemberId, Namespace};
use crate::seek::Seek;
use crate::volume::{ByteRange, VolumeIndex};

// One block-aligned piece of a delivered range with its checksum, computed by
// the namespace from bytes it had in hand. The grid folds these into slice
// verdicts without reading the member back.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Segment {
    pub range: ByteRange,
    pub crc32: u32,
    // Whether the bytes passed an independent checksum upstream. Only
    // verified segments are evidence; a damaged one marks its slices.
    pub verified: bool,
}

// A recovery object's hasher for one member's fresh bytes: run where an
// article is decoded, off the owner's thread, on bytes that sit at `offset`
// of the member. What it returns is the object's own and opaque to everyone
// else; it reaches the object through `Recovery::hashed` only when the same
// bytes are placed fresh at that offset.
pub trait Hashing: Send + Sync {
    fn hash(&self, offset: u64, bytes: &[u8]) -> Hashed;
}

// What a `Hashing` made of some bytes, for its object alone, or nothing
// when the hasher had nothing to do for them.
pub struct Hashed(Option<Box<dyn Any + Send + Sync>>);

impl Hashed {
    pub fn new<T: Any + Send + Sync>(value: T) -> Self {
        Self(Some(Box::new(value)))
    }

    // Nothing made: the hasher was asked while it was off.
    pub fn empty() -> Self {
        Self(None)
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_none()
    }

    // The value, when there is one of the type the object made it as.
    pub fn take<T: Any>(self) -> Option<T> {
        self.0?.downcast().ok().map(|value| *value)
    }
}

impl std::fmt::Debug for Hashed {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Hashed")
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SliceVerdict {
    Unknown,
    Intact,
    Damaged,
}

// What a repair attempt came to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RepairOutcome {
    // Nothing was damaged.
    Clean,
    // The damaged slices were rewritten; the namespace delivers them down
    // as repaired.
    Repaired { slices: u64 },
    // More slices are damaged than recovery blocks are reachable.
    Impossible { damaged: u64, reachable: u64 },
    // Recovery blocks are still on their way.
    Waiting,
    // The object read no recovery data it could check anything against, so
    // it rules on nothing: no member is clean or short by it. It has nothing
    // more to wait for either.
    Unread,
}

// One recovery set an object holds, as its last repair left it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SetRuling {
    // The set's own identifier as its format spells it, in lowercase hex.
    pub id: String,
    pub slice_size: u64,
    pub blocks_reachable: u64,
    pub damaged_slices: u64,
    // `None` until the set has ruled on the members bound now.
    pub outcome: Option<RepairOutcome>,
    // The ruling read member bytes back; a clean one that did not was
    // vouched for by the evidence fed as bytes passed.
    pub read: bool,
    // What the set is called where it was posted, when its object can say:
    // the file that carries it.
    pub name: Option<String>,
}

// The sets of one object that cannot rebuild what they bind, set by set.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShortSets {
    pub sets: Vec<ShortSet>,
    // Another set of the object bound members and found them whole or
    // made them so.
    pub vouched: bool,
}

// One set that ruled it cannot rebuild what it binds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShortSet {
    // What the set is called where it was posted, when its object can say.
    pub name: Option<String>,
    pub damaged: u64,
    pub reachable: u64,
    // The members it binds, which its ruling leaves short.
    pub members: BTreeSet<MemberId>,
}

// Why a recovery set bound no member at all, as the object that holds it
// says.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnboundReason {
    // No set was found in the object's volumes.
    NoSet,
    // What the set describes never arrived whole: its index, or the
    // description of a file it covers, is missing.
    Undescribed,
    // Its index arrived and could not be used: it does not read as one, or
    // it describes more than a job may hold.
    Unreadable,
    // The object found more packets or sets than it reads, and keeps none.
    TooLarge,
    // Its descriptions are whole and no member fits one.
    Unmatched,
}

// One set an object holds that bound no member, by its own identifier when
// it has one: an object that holds no set names none.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Unbound {
    pub id: Option<String>,
    pub reason: UnboundReason,
}

// What a recovery worker was at when it failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RepairOperation {
    PlanColumns,
    ExecuteColumns,
    Plan,
    Execute,
}

impl std::fmt::Display for RepairOperation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::PlanColumns => "plan column repair",
            Self::ExecuteColumns => "execute column repair",
            Self::Plan => "plan repair",
            Self::Execute => "execute repair",
        })
    }
}

// A step of a repair before its plan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RepairStep {
    Bind,
    Verify,
    Copy,
    Spend,
    Plan,
}

impl std::fmt::Display for RepairStep {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Bind => "bind",
            Self::Verify => "verify",
            Self::Copy => "copy",
            Self::Spend => "spend",
            Self::Plan => "plan",
        })
    }
}

// A worker's ephemeral operation failure, separate from its durable ruling.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RepairDiagnostic {
    pub operation: RepairOperation,
    pub context: String,
    pub error: String,
    pub causes: Vec<String>,
}

impl RepairDiagnostic {
    pub fn capture(
        operation: RepairOperation,
        context: &str,
        error: &dyn std::error::Error,
    ) -> Self {
        let mut causes = Vec::new();
        let mut source = error.source();
        while let Some(error) = source {
            causes.push(error.to_string());
            source = error.source();
        }
        Self {
            operation,
            context: context.to_owned(),
            error: error.to_string(),
            causes,
        }
    }
}

// A region of a repair's output a recovery object set aside. Only the access
// that gave it knows where it lies: the object hands it back to write, read
// or keep it.
#[derive(Debug)]
pub struct Aside(ByteRange);

impl Aside {
    // For the access that gives it: where on its output the region lies.
    pub fn over(range: ByteRange) -> Self {
        Self(range)
    }

    pub fn range(&self) -> ByteRange {
        self.0
    }

    // Where on the output `range` of the region lies, when it is in it.
    pub fn within(&self, range: ByteRange) -> Option<ByteRange> {
        let start = self.0.start.checked_add(range.start)?;
        let end = self.0.start.checked_add(range.end)?;
        (end <= self.0.end).then(|| ByteRange::new(start, end))
    }
}

// The namespace's face toward a recovery object: positional member reads
// and staged repair writes, resolved through the owner's inverse map.
pub trait MemberAccess {
    // Ephemeral worker diagnostics. The owner publishes them only when it
    // accepts the current attempt; they never change the serialized ruling.
    fn repair_error(
        &mut self,
        _operation: RepairOperation,
        _context: &str,
        _error: &dyn std::error::Error,
    ) {
    }

    fn read(&mut self, member: MemberId, range: ByteRange, into: &mut Vec<u8>) -> bool;
    // `read` straight into `into`, which is as long as `range`: whether it is
    // filled. `None` where the bytes are not all in one place, or cannot be
    // read so, and `read` is what tells.
    fn read_straight(
        &mut self,
        _member: MemberId,
        _range: ByteRange,
        _into: &mut [u8],
    ) -> Option<bool> {
        None
    }
    fn write_repaired(&mut self, member: MemberId, offset: u64, bytes: &[u8]);
    // A range the object proved bad and could not rebuild. The namespace
    // marks it damaged, as bytes that arrived failing their own check are,
    // so the member's coverage says what the object found.
    fn found_damaged(&mut self, _member: MemberId, _range: ByteRange) {}
    fn length(&self, member: MemberId) -> Option<u64>;
    // Whether the namespace has no room for this member to be rebuilt: the
    // object writes nothing into it, and a repair that would have rebuilt
    // it does not say it repaired what it covers.
    fn withheld(&self, _member: MemberId) -> bool {
        false
    }
    // Whether another set over the member ruled it clean as it stands now:
    // a set that can say no more of it need not read it back to agree.
    fn vouched(&self, _member: MemberId) -> bool {
        false
    }
    // The runs of `range` of the member that arrived, in offset order, each
    // of which reads; the bytes between them never came.
    fn arrived(&self, _member: MemberId, range: ByteRange, out: &mut Vec<ByteRange>) {
        out.push(range);
    }
    // Room for `length` bytes in the repair's output, for a recovery object
    // that rebuilds a member whole and judges it before the member takes any
    // of it. Nothing written there reaches a member unless it is kept, and
    // what is not kept goes with the output. A namespace that keeps nothing
    // for a repair answers none, and such an object cannot repair.
    fn set_aside(&mut self, _length: u64) -> Option<Aside> {
        None
    }
    // Write `bytes` at `offset` of the region: whether they are there. Bytes
    // past its end are refused. One the namespace refuses fails the repair
    // as a refused `write_repaired` does: nothing it rebuilt is applied, and
    // the object rules nothing on it.
    fn write_aside(&mut self, _aside: &Aside, _offset: u64, _bytes: &[u8]) -> bool {
        false
    }
    // The region's bytes over `range` onto the end of `into`, or false and
    // nothing.
    fn read_aside(&mut self, _aside: &Aside, _range: ByteRange, _into: &mut Vec<u8>) -> bool {
        false
    }
    // The region's first `length` bytes are the member's from its start, as
    // though each had been handed to `write_repaired`. Nothing is copied.
    fn keep_aside(&mut self, _aside: Aside, _member: MemberId, _length: u64) {}
    // How many bytes this repair writes in all when it runs: every rebuilt
    // byte it hands to `write_repaired` or sets aside, and each again as its
    // member takes it while the output still stands. Said before the first
    // write, and said again it adds. A repair that finds the disk full is
    // run again from its start, so this is the room it waits for.
    fn will_write(&mut self, _bytes: u64) {}

    // Bytes of the recovery object's own volume, which the namespace kept
    // where the object's inverse map placed them. This is where the
    // recovery data a repair spends is read from. A namespace that keeps
    // nothing for its recovery objects answers no, and they cannot repair.
    fn read_volume(
        &mut self,
        _volume: VolumeIndex,
        _range: ByteRange,
        _into: &mut Vec<u8>,
    ) -> bool {
        false
    }

    // `read_volume` as `read_straight` is `read`.
    fn read_volume_straight(
        &mut self,
        _volume: VolumeIndex,
        _range: ByteRange,
        _into: &mut [u8],
    ) -> Option<bool> {
        None
    }

    // Whether any byte of `range` of the recovery object's own volume is held
    // as damage: its article failed its own check, whatever the bytes are.
    fn volume_damaged(&self, _volume: VolumeIndex, _range: ByteRange) -> bool {
        false
    }

    // A repair has its plan: how long each of its own steps before it took,
    // by name. Told once per repair, for the namespace to report with what
    // its reads cost.
    fn planned(&mut self, _steps: &[(RepairStep, std::time::Duration)]) {}

    // A handle that reads `ranges` of the member from any thread at once,
    // for an object that reads several members, or several places of one,
    // side by side. The access counts the ranges read as `read` would have,
    // and the handle reads nothing outside them. None when the member's
    // bytes there do not all lie where such a handle reads them: the object
    // reads through `read`, one range at a time, as it would without one.
    fn shared(&mut self, _member: MemberId, _ranges: &[ByteRange]) -> Option<Box<dyn SharedRead>> {
        None
    }

    // Ask the storage to start reading `range` of the member into the page
    // cache, without waiting, for an object that reads a member in order on
    // a rotating disk and reads that range next. Whether the advice was
    // given: an access with no file open for the member, or none to advise,
    // gives none. It opens, reads and checks nothing.
    fn advise(&self, _member: MemberId, _range: ByteRange) -> bool {
        false
    }
}

// What `MemberAccess::shared` hands out: reads of one member's ranges, from
// any thread. A read of bytes outside the ranges it was handed for, or one
// the storage refuses, is no read: nothing, and false.
pub trait SharedRead: Send + Sync {
    // `into.len()` bytes of the member from `offset`, whole, or false.
    fn read_at(&self, offset: u64, into: &mut [u8]) -> bool;

    // Ask the storage to start reading `len` bytes from `offset` into the
    // page cache, without waiting, as `MemberAccess::advise` does. Only
    // within the ranges the handle was handed for.
    fn advise(&self, _offset: u64, _len: u64) -> bool {
        false
    }
}

pub trait Recovery {
    // Match the namespace's members to what this object describes, by id,
    // name or content. A member recognised by content alone is renamed
    // through the namespace, and one the object settles at another length
    // takes it there (`Namespace::take_described`): each is listed in
    // `renamed`, and its file and the object it is a volume of follow it.
    // Called whenever the
    // namespace's members, their lengths or their first bytes change, and
    // after the object learned more of what it describes. An object handed
    // its members when it was made has nothing to match.
    fn bind(&mut self, _namespace: &mut Namespace, _renamed: &mut Vec<MemberId>) {}

    // The object is bound in another namespace from now on: it moved into
    // one below, or the one it moved into went. The new namespace counts
    // its own generations and numbers its own members, so nothing the
    // object kept of the old one's says anything of the new one's: it
    // drops all of it, and its next `bind` reads the new one whole.
    fn rehomed(&mut self) {}

    // The members the last `bind` came to cover that it did not cover as it
    // began, each with the name it had then, each once, taken: read right
    // after `bind`. Each `bind` begins its report afresh, so a report not
    // taken is never read after a later one. An object whose `bind` does
    // not change what it covers reports none.
    fn take_newly(&mut self, out: &mut Vec<(MemberId, String)>);

    // The files this object describes and can rebuild that no member of
    // the namespace carries, by name and length. The owner announces each
    // once the namespace has every member it will get, so the repair has
    // a member to write it into; the next `bind` matches it by name.
    fn absent(&self, _out: &mut Vec<(String, u64)>) {}

    // Whether this object describes the member, by id, name or content.
    fn covers(&self, member: MemberId) -> bool;

    // Whether this object describes any member at all: `covers` holds for
    // some member. An object that describes nothing checked nothing, so
    // its ruling vouches for no file.
    fn covers_some(&self) -> bool;

    // Whether this object describes some member the namespace lists:
    // `covers` holds for one of `namespace.members()`. A member it covers
    // that the namespace no longer lists, gone or folded into another
    // posting, answers no. An object that keeps what it covers reads that
    // instead of the namespace.
    fn covers_any_of(&self, namespace: &Namespace) -> bool {
        namespace.members().any(|member| self.covers(member.id))
    }

    // The members `covers` holds for, each once, read off what `covers`
    // reads. An object that covers nothing lists none.
    fn covered_members(&self, _out: &mut Vec<MemberId>) {}

    // A value that changes whenever `covers` may answer otherwise for some
    // member: two reads that give the same value saw `covered_members` list
    // the same members. An object that covers nothing keeps 0.
    fn coverage_version(&self) -> u64 {
        0
    }

    // Whether what the object took since its last bind leaves a bind
    // something to do. An object that cannot tell says it does, and is
    // bound after each of its volumes' bytes.
    fn bind_due(&self) -> bool {
        true
    }

    // Whether the object has yet to learn what some set of it describes:
    // its own volumes may still say, once something asks for them. The
    // owner asks it to rule once the namespace holds every other member,
    // and the ruling says whether it waits on a volume or checked nothing.
    fn undescribed(&self) -> bool {
        false
    }

    // Whether this object's own volumes are part of the release. Recovery
    // data is spent by the job and left out; a listing is kept beside what
    // it lists.
    fn released(&self) -> bool {
        false
    }

    // Whether this object rebuilds what it covers, or only checks it. A set
    // that only checks finds damage and repairs none of it, so its volumes
    // are no data to repair with.
    fn rebuilds(&self) -> bool;

    // Whether this object's recovery is carried inside the one member it
    // covers, as a RAR volume's own record is: it repairs that member and
    // nothing beside it, so a listing over other members still rules them.
    fn carried_inside(&self) -> bool;

    // Whether a rebuild can write more than the recovery data it received:
    // a format that may name one block in many places of a file can fill a
    // missing file far larger than its recovery. The owner holds such a set
    // to the disk reserve before it goes out.
    fn outgrows_recovery(&self) -> bool;

    // Evidence as bytes pass: the namespace calls this for every covered
    // member on every delivery and every repair. It is where a ruling is
    // taken back for its input: bytes said again keep it when they are what
    // it read. Forgetting input says nothing to a set.
    fn feed(&mut self, member: MemberId, segments: &[Segment]);

    // The hasher for fresh bytes of a covered member, when the object wants
    // them hashed as they are decoded. `None` when it does not, which is
    // most objects and most members.
    fn hashing(&self, _member: MemberId) -> Option<Arc<dyn Hashing>> {
        None
    }

    // A value that changes whenever `hashing` may answer otherwise for some
    // member: the object bound, or what vouches for its sets changed. A
    // member's hasher turned off and on again leaves it where it is: the
    // hasher answers `Hashed::empty` while off. An object that never hashes
    // keeps 0.
    fn hashing_version(&self) -> u64 {
        0
    }

    // What `hashing` made of the fresh bytes `range` of the member, handed
    // over right after `feed` was told of those same bytes. A hasher the
    // object has since dropped or replaced may still answer: the object
    // ignores what it no longer waits for.
    fn hashed(&mut self, _member: MemberId, _range: ByteRange, _hashed: Hashed) {}

    // Evidence published while acknowledging this object's own repair.
    // It establishes the ruling's new input rather than invalidating it.
    fn feed_proven(&mut self, member: MemberId, segments: &[Segment]) {
        self.feed(member, segments);
    }

    // Covered members whose evidence the object wants said again, each
    // once: a set of it came to describe them after some of their bytes
    // arrived, and holds nothing of those. The namespace asks after a
    // bind, after it feeds the object and before it rules it, and feeds
    // each what its source still keeps.
    fn unfed(&mut self, _out: &mut Vec<MemberId>) {}

    // Whether `unfed` may name a member.
    fn moved(&self) -> bool {
        false
    }

    // The block sizes at whose boundaries `feed`'s checksums of the member
    // have to be cut for this object to vouch for a block of it without
    // reading it back: those of what describes the member, not of all the
    // object holds. A
    // source that cuts its checksums there, as the article decoder can,
    // gives the object its proof as the bytes pass. An object that folds
    // checksums of any alignment, or takes none, names none.
    fn block_sizes(&self, _member: MemberId, _out: &mut Vec<u64>) {}

    // The parent's other answer to a seek: this range of a covered member
    // will never come. The object learns that and nothing else, no bytes
    // and no verdict on them, and counts it against what it can still
    // reach, so it rules short the moment the refusals outrun its blocks.
    fn refused(&mut self, _member: MemberId, _range: ByteRange) {}

    // The verdict per slice of a covered member, as far as the evidence goes.
    fn verdicts(&self, member: MemberId, out: &mut Vec<SliceVerdict>);

    // Recovery blocks this object wants ahead of the normal order, given the
    // damage it knows about.
    fn wants(&self, out: &mut Vec<Seek>);

    // Repair what is damaged among the members this object covers, within
    // what `budget` grants the repair.
    fn repair(&mut self, access: &mut dyn MemberAccess, budget: Budget) -> RepairOutcome;

    // What the last repair came to, or `None` before one ran, and again
    // after a bind changed which members this object covers: the verdict
    // was on other members. One that came up short of recovery data is
    // `Waiting` while what it needs may still come, and `None` in the step
    // that is in hand or can no longer come: the owner rules again only on
    // `None`.
    fn outcome(&self) -> Option<RepairOutcome>;

    // The ruling that proves or leaves `member`: the last ruling of the
    // set that describes it, clean or repaired from one that does when more
    // than one set describes it. An object that rules set by set answers
    // from that set alone, so a sibling set ruled short does not void it;
    // any other object answers with its own outcome.
    fn ruling_of(&self, _member: MemberId) -> Option<RepairOutcome> {
        self.outcome()
    }

    // Whether a set of the object ruled `member` clean as it stands now,
    // having checked every byte of it: another set over the member may rule
    // the same on its word, without reading it back. Only an object whose
    // clean ruling is proof of the whole member says so.
    fn vouches(&self, _member: MemberId) -> bool {
        false
    }

    // The bytes of a covered member, `length` long, that a clean or repaired
    // ruling proves: what the object's checks reach. Most objects check the
    // whole member; one whose parity covers only part of it proves that
    // part, and damage outside it stays as it was.
    fn proves(&self, _member: MemberId, length: u64) -> ByteRange {
        ByteRange::new(0, length)
    }

    // Each set the object holds, in the order it repairs them. An object
    // with no sets of its own to name says nothing.
    fn sets(&self, _out: &mut Vec<SetRuling>) {}

    // What each set of this object that stands ruled it cannot rebuild what
    // it binds leaves short, when the object can say it set by set. `None`
    // when it cannot: then its own outcome rules every member it covers.
    fn short_sets(&self) -> Option<ShortSets> {
        None
    }

    // Each set the object holds that bound no member, with why, and one
    // with no identifier when it holds no set at all. Asked once, when the
    // job is done. An object that binds what it is handed says nothing.
    fn unbound(&self, _out: &mut Vec<Unbound>) {}

    // The members of the namespace whose source checksums this object
    // asks for, as a listing does that checks nothing but wants a CRC. It
    // need not cover them. `covered` says whether a set that stands covers
    // a member. Each member asked is answered once, through `evidenced`,
    // with what the source still keeps of it, which may be nothing.
    fn evidence(
        &self,
        _namespace: &Namespace,
        _covered: &dyn Fn(MemberId) -> bool,
        _out: &mut Vec<MemberId>,
    ) {
    }

    // The answer to `evidence` for one member: the source's checksums of
    // its bytes, in order. A member the source keeps none of, or only
    // some of, gets what is kept.
    fn evidenced(&mut self, _namespace: &Namespace, _member: MemberId, _segments: &[Segment]) {}

    // The members of the namespace whose bytes disagree with what this
    // object states of them, for a note. Asked once, when the job is done.
    // An object whose disagreements are its rulings says nothing.
    fn disputed(&self, _namespace: &Namespace, _out: &mut Vec<MemberId>) {}

    // How this object's repair ranks against another's over the same
    // bytes. A returned repair rewrites bytes an earlier repair wrote only
    // when its object ranks above every other set of its namespace; between
    // equals the first repair stands. Most objects rank alike.
    fn precedence(&self) -> u8 {
        0
    }
}
