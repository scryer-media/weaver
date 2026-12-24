// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Why an MCP tool refused: a tool error's `reason`, or a JSON-RPC error's
// `data.reason`. A released reason is API: the sentence beside it may be
// reworded, but a reason is never renamed, reused or repurposed.

macro_rules! tool_reasons {
    ($($(#[$meta:meta])* $name:ident => $text:literal,)+) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub(in crate::http) enum ToolReason {
            $($(#[$meta])* $name,)+
        }

        impl ToolReason {
            #[cfg(test)]
            pub(in crate::http) const ALL: &'static [Self] = &[$(Self::$name,)+];

            pub(in crate::http) const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$name => $text,)+
                }
            }
        }
    };
}

tool_reasons! {
    // A tool name that is not served.
    ToolUnknown => "MCP_TOOL_UNKNOWN",
    // A tool argument that is missing, the wrong type or not taken.
    ArgumentsInvalid => "MCP_ARGUMENTS_INVALID",
    // A run tool's result past its byte cap.
    ResultTooLarge => "MCP_RESULT_TOO_LARGE",
    // A confirmation token presented for a call other than its own.
    ConfirmationMismatch => "MCP_CONFIRMATION_MISMATCH",
    // A confirmation token that is unknown, expired or spent.
    ConfirmationUnknown => "MCP_CONFIRMATION_UNKNOWN",
    // A query sent to the mutation tool, or the reverse.
    OperationKindMismatch => "MCP_OPERATION_KIND_MISMATCH",
    // No catalog operation has the name, or none in the named skill.
    OperationUnknown => "MCP_OPERATION_UNKNOWN",
    // The name has differing texts in several skills and none was named.
    OperationAmbiguous => "MCP_OPERATION_AMBIGUOUS",
    // No served operation is in the named skill.
    SkillUnknown => "MCP_SKILL_UNKNOWN",
    // The served schema could not be read.
    SchemaUnreadable => "MCP_SCHEMA_UNREADABLE",
    // A diagnostics tool called with a scope below ADMIN.
    AdminRequired => "MCP_ADMIN_REQUIRED",
    // A log search pattern that is too long, not a regular expression, or
    // too large once compiled.
    LogPatternInvalid => "MCP_LOG_PATTERN_INVALID",
}
