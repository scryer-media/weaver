// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What narrows a list: a text of the name, categories, and ids.

use std::collections::{BTreeSet, HashSet};

use weaver_server_core::settings::model::SharedConfig;
use weaver_server_core::{JobId, JobInfo};

use super::ids;
use super::request::Params;
use crate::http::facade_shared::release_name;

#[derive(Clone, Debug, Default)]
pub(super) struct Filter {
    // In lower case.
    pub(super) search: Option<String>,
    // A job with no category counts as the empty one.
    pub(super) categories: Option<BTreeSet<String>>,
    pub(super) ids: Option<HashSet<JobId>>,
}

impl Filter {
    pub(super) async fn of(params: &Params, config: &SharedConfig) -> Self {
        let mut categories = None;
        if let Some(asked) = params.filled("cat").or_else(|| params.filled("category")) {
            let mut wanted = BTreeSet::new();
            for name in ids::comma_list(asked) {
                match category(Some(name)) {
                    Some(name) => {
                        let configured = weaver_server_core::ingest::resolve_submission_category(
                            config,
                            Some(name),
                        )
                        .await
                        .ok()
                        .flatten();
                        wanted.extend(configured);
                        wanted.insert(name.to_string());
                    }
                    None => {
                        wanted.insert(String::new());
                    }
                }
            }
            categories = (!wanted.is_empty()).then_some(wanted);
        }
        Self {
            search: params.filled("search").map(str::to_lowercase),
            categories,
            ids: params
                .filled("nzo_ids")
                .map(|names| ids::comma_list(names).filter_map(ids::parse).collect()),
        }
    }

    pub(super) fn takes(&self, job: &JobInfo) -> bool {
        self.ids
            .as_ref()
            .is_none_or(|wanted| wanted.contains(&job.job_id))
            && self
                .categories
                .as_ref()
                .is_none_or(|wanted| wanted.contains(job.category.as_deref().unwrap_or_default()))
            && self.search.as_ref().is_none_or(|text| {
                shown_name(&job.name, &job.metadata)
                    .to_lowercase()
                    .contains(text)
            })
    }
}

// The category a client names, none for the words that stand for no category.
pub(super) fn category(name: Option<&str>) -> Option<&str> {
    name.map(str::trim).filter(|name| {
        !name.is_empty()
            && *name != "*"
            && !name.eq_ignore_ascii_case("none")
            && !name.eq_ignore_ascii_case("default")
    })
}

// The name a job is listed under.
pub(super) fn shown_name(name: &str, metadata: &[(String, String)]) -> String {
    let title = weaver_server_core::ingest::original_release_title(name, metadata);
    release_name(&title, name).to_string()
}
