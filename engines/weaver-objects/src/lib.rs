// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Weaver's format objects. Every format-specific object lives here, one
// module per format, behind the graph's format-blind `Object` and `Recovery`
// faces; nothing outside a format's own module knows its fields. The graph
// asks for an object by kind through `build`.

mod beside;
mod byte_value;
pub mod crypt;
mod elimination;
pub mod engine;
mod grid;
mod kept;
pub mod keys;
mod lent;
mod lost;
pub mod par2;
pub mod par3;
mod past_hole;
mod placed;
mod quiet;
pub mod rar_engine;
pub mod rar_record;
pub mod rar_recovery;
pub mod rar_store;
mod recovery_volume;
mod runs;
mod said;
pub mod sevenz_engine;
pub mod sevenz_store;
pub mod sfv;
mod split;
pub mod split_store;
pub mod stream;
pub mod tar;
mod verdict;
mod verify_pool;
pub mod zip;
pub mod zip_engine;

#[cfg(test)]
mod testing;

use weaver_graph::{
    Budget, Builder, Durable, Facts, Kind, NodeId, Object, ObjectId, Placement, RecoveryKind,
    Restore, RestoreError, Tree, VolumeIndex,
};

// What a container may carry after its own end: a recovery set over it,
// known by the magic its first packet opens with.
pub(crate) const RECOVERY: [(&[u8; 8], RecoveryKind); 2] = [
    (b"PAR2\0PKT", RecoveryKind::Par2),
    (b"PAR3\0PKT", RecoveryKind::Par3),
];

// Where a span of `len` bytes from `at` ends, when a position can say so. A
// span is told from its own start by a signed shift, so the start must fit
// one, and the end must fit a position.
pub(crate) fn span_end(at: u64, len: u64) -> Option<u64> {
    i64::try_from(at).ok()?;
    at.checked_add(len)
}

// The object for a kind this crate has, or `None` for one it has not. An
// object that decodes as it places, as a 7z store parses its header, holds
// to what `budget` grants it.
pub fn build(kind: Kind, id: ObjectId, budget: Budget) -> Option<Box<dyn Object>> {
    match kind {
        Kind::Par2 => Some(Box::new(par2::Par2::new(id))),
        Kind::Par3 => Some(Box::new(par3::Par3::new(id))),
        Kind::RarEngine => Some(Box::new(rar_engine::RarEngine::new())),
        Kind::RarStore => Some(Box::new(rar_store::RarStore::new())),
        Kind::SevenZipEngine => Some(Box::new(sevenz_engine::SevenZipEngine::new())),
        Kind::SevenZipStore => Some(Box::new(sevenz_store::SevenZipStore::new().within(budget))),
        Kind::Sfv => Some(Box::new(sfv::Sfv::new(id))),
        Kind::RarRecovery => Some(Box::new(rar_recovery::RarRecovery::new(id))),
        Kind::RarRecord => Some(Box::new(rar_record::RarRecord::new())),
        Kind::Tar => Some(Box::new(tar::Tar::new().within(budget))),
        Kind::Xz => Some(Box::new(stream::XzStream::new().within(budget))),
        Kind::Gzip => Some(Box::new(stream::GzipStream::new().within(budget))),
        Kind::Bzip2 => Some(Box::new(stream::Bzip2Stream::new().within(budget))),
        Kind::Zstd => Some(Box::new(stream::ZstdStream::new().within(budget))),
        Kind::Brotli => Some(Box::new(stream::BrotliStream::new().within(budget))),
        Kind::Deflate => Some(Box::new(stream::DeflateStream::new().within(budget))),
        Kind::Split => Some(Box::new(split_store::SplitStore::new())),
        Kind::Zip => Some(Box::new(zip::Zip::new().within(budget))),
        Kind::ZipEngine => Some(Box::new(zip_engine::ZipEngine::new())),
    }
}

// The object of the kind a blob names, at the state the blob describes,
// held to what `budget` grants it as `build` holds a new one.
pub fn restore(facts: &Facts, budget: Budget) -> Result<Box<dyn Object>, RestoreError> {
    fn back<T: Durable + Object + 'static>(facts: &Facts) -> Result<Box<dyn Object>, RestoreError> {
        Ok(Box::new(facts.read::<T>(facts.kind)?))
    }
    fn streamed<D: stream::Decoder>(
        facts: &Facts,
        budget: Budget,
    ) -> Result<Box<dyn Object>, RestoreError> {
        Ok(Box::new(stream::restore::<D>(facts)?.within(budget)))
    }
    match facts.kind {
        Kind::Par2 => par2::facts::restore(facts),
        Kind::Par3 => par3::facts::restore(facts),
        Kind::RarStore => rar_store::facts::restore(facts),
        Kind::RarEngine => back::<rar_engine::RarEngine>(facts),
        Kind::SevenZipEngine => back::<sevenz_engine::SevenZipEngine>(facts),
        Kind::SevenZipStore => Ok(Box::new(
            facts
                .read::<sevenz_store::SevenZipStore>(facts.kind)?
                .within(budget),
        )),
        Kind::Sfv => back::<sfv::Sfv>(facts),
        Kind::RarRecovery => back::<rar_recovery::RarRecovery>(facts),
        Kind::RarRecord => back::<rar_record::RarRecord>(facts),
        Kind::Tar => Ok(Box::new(facts.read::<tar::Tar>(facts.kind)?.within(budget))),
        Kind::Xz => streamed::<stream::Xz>(facts, budget),
        Kind::Gzip => streamed::<stream::Gzip>(facts, budget),
        Kind::Bzip2 => streamed::<stream::Bzip2>(facts, budget),
        Kind::Zstd => streamed::<stream::Zstd>(facts, budget),
        Kind::Brotli => streamed::<stream::Brotli>(facts, budget),
        Kind::Deflate => streamed::<stream::Deflate>(facts, budget),
        Kind::Split => back::<split_store::SplitStore>(facts),
        Kind::Zip => Ok(Box::new(facts.read::<zip::Zip>(facts.kind)?.within(budget))),
        Kind::ZipEngine => back::<zip_engine::ZipEngine>(facts),
    }
}

// The graph's builder over `build`, granting what `budget` grants.
#[derive(Clone, Debug, Default)]
pub struct Objects {
    pub budget: Budget,
}

impl Builder for Objects {
    fn build(&mut self, kind: Kind, id: ObjectId) -> Option<Box<dyn Object>> {
        build(kind, id, self.budget.clone())
    }

    // The objects keep no bytes: the owner that wraps them reads its own.
    fn read(&self, _: &Tree, _: NodeId, _: VolumeIndex, _: &Placement, _: &mut Vec<u8>) -> bool {
        false
    }
}

impl Restore for Objects {
    fn restore(&self, facts: &Facts) -> Result<Box<dyn Object>, RestoreError> {
        restore(facts, self.budget.clone())
    }
}
