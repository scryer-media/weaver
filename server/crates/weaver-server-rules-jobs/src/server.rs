// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The rules service as the server runs it.

use std::sync::Arc;

use weaver_server_composition::Database;
use weaver_server_orchestration::rss::RssService;
use weaver_server_pipeline::SchedulerHandle;
use weaver_server_rules::{JobSource, RulesError, RulesService};
use weaver_server_rules_store::RulesStore;
use weaver_server_settings::settings::model::SharedConfig;
use weaver_server_torrents::torrents::service::TorrentService;

use crate::{Actions, QueueSource, Scripts, SystemClock, TorrentSource, UploadSource, Uploads};

pub type Rules =
    RulesService<Arc<dyn JobSource>, Actions<Scripts, RssService>, SystemClock, Database>;

/// The running rules service, and the scripts its rules started.
#[derive(Clone)]
pub struct RulesServer {
    rules: Arc<Rules>,
    scripts: Scripts,
}

impl RulesServer {
    /// Takes on the scripts rules had waiting, then starts judging jobs, on the
    /// runtime of the caller. Called once the jobs a restart found are in the
    /// queue.
    pub async fn start(
        db: Database,
        scheduler: SchedulerHandle,
        torrents: Option<TorrentService>,
        uploads: Option<Uploads>,
        searches: Option<RssService>,
        config: SharedConfig,
    ) -> Result<Self, RulesError> {
        let state = scheduler.state().clone();
        let mut sources: Vec<Arc<dyn JobSource>> =
            vec![Arc::new(QueueSource::new(state.clone(), db.clone()))];
        if let Some(torrents) = &torrents {
            sources.push(Arc::new(TorrentSource::new(torrents.clone())));
        }
        if let Some(uploads) = &uploads {
            sources.push(Arc::new(UploadSource::new(uploads.clone(), db.clone())));
        }
        let scripts = Scripts::new(state, torrents.clone(), uploads.clone(), db.clone(), config);
        scripts.recover().await;
        let actions = Actions::new(
            scheduler,
            torrents,
            uploads,
            db.clone(),
            scripts.clone(),
            searches,
        );
        let rules = Rules::start(sources, actions, SystemClock::new(), RulesStore::new(db))?;
        Ok(Self {
            rules: Arc::new(rules),
            scripts,
        })
    }

    pub fn rules(&self) -> &Arc<Rules> {
        &self.rules
    }

    /// Ends the scripts rules started, then the judging, once what it was
    /// doing is written.
    pub async fn stop(&self) {
        self.scripts.stop().await;
        if let Err(error) = self.rules.shutdown().await {
            tracing::error!(%error, "the rules service did not stop cleanly");
        }
    }
}
