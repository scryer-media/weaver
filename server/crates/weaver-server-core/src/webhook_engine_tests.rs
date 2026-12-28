// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A saved webhook read back on each database engine: on SQLite, and on the
// PostgreSQL server `WEAVER_TEST_POSTGRES_URL` names (skipped when it names
// none).

use crate::operations::backup::{drop_postgres_backup_test_schema, open_postgres_backup_test_db};
use crate::persistence::Database;
use crate::post_processing::handlers::hold_queue_for_test;
use crate::proxies::ProxyRuntime;
use crate::webhooks::{
    ContentType, Method, QueueEvent, SecretEdit, WebhookEdit, WebhookRoute, WebhookService,
};

fn edit(enabled: bool) -> WebhookEdit {
    WebhookEdit {
        name: "to the receiver".into(),
        enabled,
        events: vec![QueueEvent::RouteDown],
        method: Method::Post,
        address: "http://127.0.0.1:9/hook".into(),
        route: WebhookRoute::Outbound,
        content_type: ContentType::Json,
        body_template: None,
        headers: Vec::new(),
        username: None,
        password: SecretEdit::Keep,
        signing_secret: SecretEdit::Keep,
    }
}

fn read_back_as_saved(db: Database) {
    hold_queue_for_test(&db);
    let proxies = ProxyRuntime::new(db.clone(), tokio::runtime::Handle::current()).unwrap();
    let service = WebhookService::start(db, proxies).unwrap();
    let on = service.add(edit(true)).unwrap();
    let off = service.add(edit(false)).unwrap();

    assert!(service.webhook(on).unwrap().unwrap().enabled);
    assert!(!service.webhook(off).unwrap().unwrap().enabled);
    let listed: Vec<_> = service
        .list(None, 10)
        .unwrap()
        .into_iter()
        .map(|webhook| (webhook.id, webhook.enabled))
        .collect();
    assert_eq!(listed, [(on, true), (off, false)]);

    service.set_enabled(on, false).unwrap();
    service.set_enabled(off, true).unwrap();
    assert!(!service.webhook(on).unwrap().unwrap().enabled);
    assert!(service.webhook(off).unwrap().unwrap().enabled);
}

#[tokio::test]
async fn a_saved_webhook_is_read_back_on_sqlite() {
    read_back_as_saved(Database::open_in_memory().unwrap());
}

#[tokio::test]
async fn a_saved_webhook_is_read_back_on_postgres() {
    let Some((db, admin, schema)) = open_postgres_backup_test_db("webhook_read_back").await else {
        return;
    };
    read_back_as_saved(db);
    drop_postgres_backup_test_schema(admin, schema).await;
}
