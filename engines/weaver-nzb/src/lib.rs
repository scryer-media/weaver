// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

pub mod analysis;
pub mod content_sniff;
pub mod delivery_rename;
pub mod deobfuscate;
pub mod error;
pub mod parser;
pub mod post_check;
pub mod types;
pub mod writer;

pub use content_sniff::{SNIFF_BYTES, sniff_extension};
pub use delivery_rename::{
    DeliveredFile, PlannedRename, RecoveryNaming, lacks_extension, looks_obfuscated_for_delivery,
    plan_content_extensions, plan_renames, select_rename_candidate, set_names_obfuscated,
};
pub use deobfuscate::{
    contains_protected_media_structure, extract_filename, is_archive_part_name, is_obfuscated,
    is_protected_media_structure,
};
pub use error::{LimitFault, LimitSetting, NzbError, NzbField, NzbWriteRefusal, XmlFault};
pub use parser::{
    FileParseDiagnostics, NzbNames, ParseDiagnostics, parse_nzb, parse_nzb_names_reader,
    parse_nzb_reader, parse_nzb_reader_files, parse_nzb_with_diagnostics,
};
pub use post_check::{
    HashKind, HeaderProblem, INCOMPLETE_META, INCOMPLETE_META_VALUE, MessageIdProblem,
    NzbCheckFault, ParseProblem, PasswordProblem, PostedCut, PostedFile, PostedManifest,
    PostedPart, RoundTripBreak, SizeProblem, check_nzb_well_formed, check_posted_nzb,
    file_hash_tags, is_incomplete, par2_pin_tags, parse_file_hash,
};
pub use types::{Nzb, NzbFile, NzbMeta, NzbSegment};
pub use writer::{SEGMENT_BYTES_LIMIT, write_nzb};
