// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum NzbError {
    #[error("XML parse error: {0}")]
    Xml(XmlFault),

    #[error("NZB contains no files")]
    EmptyNzb,

    #[error("NZB resource limit exceeded: {0}")]
    ResourceLimit(LimitFault),

    // The writer refused the document. `file` is the index of the file the
    // refused field belongs to; a field of the head has none. No refusal
    // carries the field's value.
    #[error("cannot write NZB {field}{}: {refusal}", file_suffix(*.file))]
    Unwritable {
        field: NzbField,
        file: Option<usize>,
        refusal: NzbWriteRefusal,
    },
}

// Why the document does not read as XML.
#[derive(Debug, Clone, Error)]
pub enum XmlFault {
    #[error("{0}")]
    Document(quick_xml::Error),
    #[error("{0}")]
    Attribute(quick_xml::events::attributes::AttrError),
    #[error("invalid character reference")]
    CharacterReference,
}

// Two failed reads of the source are the same one by their kind.
impl PartialEq for XmlFault {
    fn eq(&self, other: &Self) -> bool {
        use quick_xml::Error as Xml;
        match (self, other) {
            (Self::Document(Xml::Io(one)), Self::Document(Xml::Io(two))) => {
                one.kind() == two.kind()
            }
            (Self::Document(Xml::Syntax(one)), Self::Document(Xml::Syntax(two))) => one == two,
            (Self::Document(Xml::IllFormed(one)), Self::Document(Xml::IllFormed(two))) => {
                one == two
            }
            (Self::Document(Xml::InvalidAttr(one)), Self::Document(Xml::InvalidAttr(two)))
            | (Self::Attribute(one), Self::Attribute(two)) => one == two,
            (Self::Document(Xml::Encoding(one)), Self::Document(Xml::Encoding(two))) => one == two,
            (Self::Document(Xml::Escape(one)), Self::Document(Xml::Escape(two))) => one == two,
            (Self::CharacterReference, Self::CharacterReference) => true,
            (Self::Document(_) | Self::Attribute(_) | Self::CharacterReference, _) => false,
        }
    }
}

impl Eq for XmlFault {}

impl From<quick_xml::Error> for NzbError {
    fn from(error: quick_xml::Error) -> Self {
        Self::Xml(XmlFault::Document(error))
    }
}

impl From<quick_xml::events::attributes::AttrError> for NzbError {
    fn from(error: quick_xml::events::attributes::AttrError) -> Self {
        Self::Xml(XmlFault::Attribute(error))
    }
}

// The bound a document went past, or the setting of one that does not read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum LimitFault {
    #[error("invalid {0} limit")]
    Setting(LimitSetting),
    #[error("XML byte cap is too large to enforce")]
    XmlCapUnenforceable,
    #[error("XML document exceeds {max} bytes")]
    XmlBytes { max: usize },
    #[error("message-ID fan-out exceeds {max} placements")]
    MessageIdUses { max: usize },
    #[error("NZB has more than {max} segments")]
    Segments { max: usize },
    #[error("declared segment bytes overflow u64")]
    DeclaredOverflow,
    #[error("declared segment bytes exceed cap {max}")]
    DeclaredBytes { max: u64 },
    #[error("NZB has more than {max} files")]
    Files { max: usize },
}

// A bound the environment sets, shown as its variable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LimitSetting {
    XmlBytes,
    Files,
    Segments,
    DeclaredBytes,
    MessageIdUses,
}

impl LimitSetting {
    pub const fn variable(self) -> &'static str {
        match self {
            Self::XmlBytes => "WEAVER_NZB_MAX_XML_BYTES",
            Self::Files => "WEAVER_NZB_MAX_FILES",
            Self::Segments => "WEAVER_NZB_MAX_SEGMENTS",
            Self::DeclaredBytes => "WEAVER_NZB_MAX_DECLARED_BYTES",
            Self::MessageIdUses => "WEAVER_NZB_MAX_MESSAGE_ID_USES",
        }
    }
}

impl std::fmt::Display for LimitSetting {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.variable())
    }
}

// A part of the document the writer writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum NzbField {
    #[error("document")]
    Document,
    #[error("title")]
    Title,
    #[error("password")]
    Password,
    #[error("tag")]
    Tag,
    #[error("tag key")]
    TagKey,
    #[error("poster")]
    Poster,
    #[error("subject")]
    Subject,
    #[error("groups")]
    Groups,
    #[error("group")]
    Group,
    #[error("segments")]
    Segments,
    #[error("message_id")]
    MessageId,
    #[error("bytes")]
    Bytes,
}

// Why the writer refused a field or the document.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum NzbWriteRefusal {
    #[error("character U+{0:04X} is not allowed in XML")]
    ForbiddenCharacter(u32),

    #[error("empty")]
    Empty,

    #[error("file has no segments")]
    NoSegments,

    #[error("segment {number} has no message-ID")]
    NoMessageId { number: u32 },

    #[error("segment {number} declares {bytes} bytes")]
    SegmentBytes { number: u32, bytes: u32 },

    #[error("{count} files, the parser takes at most {limit}")]
    TooManyFiles { count: usize, limit: usize },

    #[error("{count} segments, the parser takes at most {limit}")]
    TooManySegments { count: usize, limit: usize },

    #[error("{total} declared bytes, the parser takes at most {limit}")]
    DeclaredBytes { total: u64, limit: u64 },

    #[error("{bytes} bytes of XML, the parser takes at most {limit}")]
    DocumentTooLarge { bytes: usize, limit: usize },
}

fn file_suffix(file: Option<usize>) -> String {
    file.map(|index| format!(" of file {index}"))
        .unwrap_or_default()
}
