// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Proving the engine types Send and Sync goes deeper than the default limit.

use weaver_server_core::servers::persistence::ServersPersistenceQueries;
use weaver_server_core::servers::queries::ServersQueries;

use crate::common::{
    BlockingDbOperation, FailingDbOperation, TestHarness, assert_has_errors, assert_no_errors,
    local_request, response_data,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::Duration;
use weaver_nntp::transfer::StableServerId;
use weaver_server_core::auth::CallerScope;

struct ScriptStep {
    expect_prefix: Option<&'static str>,
    response: &'static [u8],
}

async fn read_command_line(socket: &mut TcpStream) -> String {
    let mut buf = Vec::new();
    loop {
        let mut byte = [0u8; 1];
        let n = socket.read(&mut byte).await.unwrap();
        assert!(n > 0, "client closed connection before command completed");
        buf.push(byte[0]);
        if byte[0] == b'\n' {
            break;
        }
    }
    String::from_utf8(buf).unwrap()
}

async fn spawn_scripted_server(steps: Vec<ScriptStep>) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        for step in steps {
            if let Some(prefix) = step.expect_prefix {
                loop {
                    let line = read_command_line(&mut socket).await;
                    // Setup no longer sends this by default, but a server the
                    // process has learned to send it to still does. Tolerate
                    // it so only the scripts that assert it model it.
                    if line.starts_with("MODE READER") && !prefix.starts_with("MODE READER") {
                        socket
                            .write_all(b"500 MODE READER unsupported\r\n")
                            .await
                            .unwrap();
                        socket.flush().await.unwrap();
                        continue;
                    }
                    assert!(
                        line.starts_with(prefix),
                        "expected command starting with {prefix:?}, got {line:?}"
                    );
                    break;
                }
            }
            if !step.response.is_empty() {
                socket.write_all(step.response).await.unwrap();
                socket.flush().await.unwrap();
            }
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    });

    port
}

#[tokio::test]
async fn list_servers_empty() {
    let h = TestHarness::new().await;
    let resp = h.execute("{ servers { id } }").await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    let servers = data["servers"].as_array().unwrap();
    assert!(servers.is_empty());
}

#[tokio::test]
async fn list_servers_survives_tls_diagnostics_load_failure() {
    let h = TestHarness::new().await;
    let mut ids = Vec::new();
    for index in 0..40 {
        let resp = h
            .execute(&format!(
                r#"mutation {{
                    addServer(input: {{
                        host: "news{index}.example.com",
                        port: 119,
                        tls: false,
                        connections: 5,
                        active: false
                    }}) {{ id }}
                }}"#
            ))
            .await;
        assert_no_errors(&resp);
        ids.push(response_data(&resp)["addServer"]["id"].as_u64().unwrap());
    }

    let _failing = FailingDbOperation::new("servers.query.tls_diagnostics");
    let resp = h.execute("{ servers { id host tlsCipherSuite } }").await;
    assert_no_errors(&resp);
    let servers = response_data(&resp)["servers"].as_array().unwrap().clone();
    let listed: Vec<u64> = servers
        .iter()
        .map(|server| server["id"].as_u64().unwrap())
        .collect();
    assert_eq!(listed, ids);
    for (index, server) in servers.iter().enumerate() {
        assert_eq!(
            server["host"].as_str().unwrap(),
            format!("news{index}.example.com")
        );
        assert!(server["tlsCipherSuite"].is_null());
    }
}

#[tokio::test]
async fn server_survives_tls_diagnostics_load_failure() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                addServer(input: {
                    host: "news.example.com",
                    port: 119,
                    tls: false,
                    connections: 5,
                    active: false
                }) { id }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    let id = response_data(&resp)["addServer"]["id"].as_u64().unwrap();

    let _failing = FailingDbOperation::new("servers.query.server.tls_diagnostics");
    let resp = h
        .execute(&format!(
            "{{ server(id: {id}) {{ id host tlsCipherSuite }} }}"
        ))
        .await;
    assert_no_errors(&resp);
    let server = &response_data(&resp)["server"];
    assert_eq!(server["host"].as_str().unwrap(), "news.example.com");
    assert!(server["tlsCipherSuite"].is_null());
}

#[tokio::test]
async fn has_configured_servers_reflects_presence() {
    let h = TestHarness::new().await;
    let resp = h.execute("{ hasConfiguredServers }").await;
    assert_no_errors(&resp);
    assert!(
        !response_data(&resp)["hasConfiguredServers"]
            .as_bool()
            .unwrap()
    );

    h.execute(
        r#"mutation {
            addServer(input: {
                host: "news.example.com",
                port: 119,
                tls: false,
                connections: 5,
                active: false
            }) { id }
        }"#,
    )
    .await;

    let resp = h.execute("{ hasConfiguredServers }").await;
    assert_no_errors(&resp);
    assert!(
        response_data(&resp)["hasConfiguredServers"]
            .as_bool()
            .unwrap()
    );
}

#[tokio::test]
async fn server_list_does_not_expose_username_field() {
    let h = TestHarness::new().await;
    let resp = h.execute("{ servers { username } }").await;
    assert_has_errors(&resp);
}

#[tokio::test]
async fn add_server_basic() {
    let h = TestHarness::new().await;
    let port = spawn_scripted_server(vec![
        ScriptStep {
            expect_prefix: None,
            response: b"200 ready\r\n",
        },
        ScriptStep {
            expect_prefix: Some("CAPABILITIES"),
            response: b"500 unknown\r\n",
        },
        ScriptStep {
            expect_prefix: Some("QUIT"),
            response: b"205 bye\r\n",
        },
    ])
    .await;
    let resp = h
        .execute(&format!(
            r#"mutation {{
                addServer(input: {{
                    host: "127.0.0.1",
                    port: {port},
                    tls: false,
                    connections: 5
                }}) {{
                    id
                    host
                    port
                    tls
                    connections
                }}
            }}"#,
        ))
        .await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    let server = &data["addServer"];
    assert!(server["id"].as_u64().unwrap() > 0);
    assert_eq!(server["host"].as_str().unwrap(), "127.0.0.1");
    assert_eq!(server["port"].as_u64().unwrap(), port as u64);
    assert!(!server["tls"].as_bool().unwrap());
    assert_eq!(server["connections"].as_u64().unwrap(), 5);
}

#[tokio::test]
async fn server_download_limits_roundtrip_preserve_and_reset() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                addServer(input: {
                    host: "news.example.com",
                    port: 119,
                    tls: false,
                    connections: 5,
                    active: false,
                    maxDownloadSpeed: 2500000,
                    downloadQuota: {
                        enabled: true,
                        limitBytes: 9000000,
                        period: WEEKLY,
                        resetTimeMinutesLocal: 375,
                        weeklyResetWeekday: THU,
                        monthlyResetDay: 31
                    }
                }) {
                    id
                    maxDownloadSpeed
                    downloadQuota {
                        enabled
                        limitBytes
                        period
                        resetTimeMinutesLocal
                        weeklyResetWeekday
                        monthlyResetDay
                        lifetimeBytes
                        usedBytes
                        reservedBytes
                        remainingBytes
                        blocked
                        windowStartsAtEpochMs
                        windowEndsAtEpochMs
                        timezoneName
                        timezone { name offsetSeconds }
                    }
                }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    let added = &response_data(&resp)["addServer"];
    let id = added["id"].as_u64().unwrap();
    assert_eq!(added["maxDownloadSpeed"].as_u64(), Some(2_500_000));
    let quota = &added["downloadQuota"];
    assert!(quota["enabled"].as_bool().unwrap());
    assert_eq!(quota["limitBytes"].as_u64(), Some(9_000_000));
    assert_eq!(quota["period"].as_str(), Some("WEEKLY"));
    assert_eq!(quota["resetTimeMinutesLocal"].as_u64(), Some(375));
    assert_eq!(quota["weeklyResetWeekday"].as_str(), Some("THU"));
    assert_eq!(quota["monthlyResetDay"].as_u64(), Some(31));
    assert_eq!(quota["remainingBytes"].as_u64(), Some(9_000_000));
    assert_eq!(quota["usedBytes"].as_u64(), Some(0));
    assert!(
        quota["timezoneName"]
            .as_str()
            .is_some_and(|value| !value.is_empty())
    );
    assert!(quota["timezone"]["offsetSeconds"].is_i64());

    let resp = h
        .execute(&format!(
            r#"mutation {{
                updateServer(id: {id}, input: {{
                    host: "news.example.com",
                    port: 119,
                    tls: false,
                    connections: 8,
                    active: false
                }}) {{
                    maxDownloadSpeed
                    downloadQuota {{ enabled limitBytes period remainingBytes }}
                }}
            }}"#
        ))
        .await;
    assert_no_errors(&resp);
    let updated = &response_data(&resp)["updateServer"];
    assert_eq!(updated["maxDownloadSpeed"].as_u64(), Some(2_500_000));
    assert_eq!(
        updated["downloadQuota"]["limitBytes"].as_u64(),
        Some(9_000_000)
    );
    assert_eq!(updated["downloadQuota"]["period"].as_str(), Some("WEEKLY"));

    let server_id = u32::try_from(id).unwrap();
    let control = h
        .server_transfer_policy
        .transfer_registry()
        .control(StableServerId(server_id));
    let mut permit = control.try_reserve(1_000_000).unwrap();
    permit.record_blocking(1_000_000);
    permit.finish();
    let before_reset = h.server_transfer_policy.snapshot(server_id).unwrap();
    assert_eq!(before_reset.lifetime_bytes, 1_000_000);
    assert_eq!(before_reset.used_bytes, 1_000_000);

    let reset_mutation = format!(
        r#"mutation {{
                resetServerDownloadQuotaUsage(id: {id}) {{
                    id
                    downloadQuota {{ lifetimeBytes usedBytes reservedBytes remainingBytes blocked }}
                }}
            }}"#
    );
    let forbidden = h.execute_as(&reset_mutation, CallerScope::Control).await;
    assert_has_errors(&forbidden);
    assert!(format!("{:?}", forbidden.errors).contains("FORBIDDEN"));
    assert_eq!(
        h.server_transfer_policy
            .snapshot(server_id)
            .unwrap()
            .used_bytes,
        1_000_000
    );

    let resp = h.execute(&reset_mutation).await;
    assert_no_errors(&resp);
    let reset = &response_data(&resp)["resetServerDownloadQuotaUsage"]["downloadQuota"];
    assert_eq!(reset["lifetimeBytes"].as_u64(), Some(1_000_000));
    assert_eq!(reset["usedBytes"].as_u64(), Some(0));
    assert_eq!(reset["reservedBytes"].as_u64(), Some(0));
    assert_eq!(reset["remainingBytes"].as_u64(), Some(9_000_000));
    assert!(!reset["blocked"].as_bool().unwrap());
}

#[tokio::test]
async fn enabled_server_download_quota_requires_positive_limit() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                addServer(input: {
                    host: "news.example.com",
                    port: 119,
                    tls: false,
                    connections: 5,
                    active: false,
                    downloadQuota: { enabled: true, limitBytes: 0 }
                }) { id }
            }"#,
        )
        .await;
    assert_has_errors(&resp);
    assert!(resp.errors[0].message.contains("greater than zero"));
}

#[tokio::test]
async fn add_server_with_tls() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                addServer(input: {
                    host: "news.example.com",
                    port: 563,
                    tls: true,
                    connections: 10,
                    active: false
                }) {
                    id
                    host
                    port
                    tls
                }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    let server = &data["addServer"];
    assert_eq!(server["port"].as_u64().unwrap(), 563);
    assert!(server["tls"].as_bool().unwrap());
}

#[tokio::test]
async fn add_server_with_auth() {
    let h = TestHarness::new().await;
    let port = spawn_scripted_server(vec![
        ScriptStep {
            expect_prefix: None,
            response: b"200 ready\r\n",
        },
        ScriptStep {
            expect_prefix: Some("AUTHINFO USER"),
            response: b"381 password required\r\n",
        },
        ScriptStep {
            expect_prefix: Some("AUTHINFO PASS"),
            response: b"281 authentication accepted\r\n",
        },
        ScriptStep {
            expect_prefix: Some("CAPABILITIES"),
            response: b"500 unknown\r\n",
        },
        ScriptStep {
            expect_prefix: Some("QUIT"),
            response: b"205 bye\r\n",
        },
    ])
    .await;
    let resp = h
        .execute(&format!(
            r#"mutation {{
                addServer(input: {{
                    host: "127.0.0.1",
                    port: {port},
                    tls: false,
                    connections: 5,
                    username: "user",
                    password: "pass"
                }}) {{
                    id
                    host
                }}
            }}"#,
        ))
        .await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    let server = &data["addServer"];
    let id = server["id"].as_u64().unwrap();
    // Password is intentionally not exposed in the Server output type.
    assert!(server.get("password").is_none());

    let resp = h
        .execute(&format!(
            r#"{{
                server(id: {id}) {{
                    id
                    username
                }}
            }}"#,
        ))
        .await;
    assert_no_errors(&resp);
    let detail = &response_data(&resp)["server"];
    assert_eq!(detail["username"].as_str().unwrap(), "user");
    assert!(detail.get("password").is_none());
}

#[tokio::test]
async fn add_multiple_servers() {
    let h = TestHarness::new().await;
    h.execute(
        r#"mutation {
            addServer(input: {
                host: "news1.example.com",
                port: 119,
                tls: false,
                connections: 5,
                active: false
            }) { id }
        }"#,
    )
    .await;

    h.execute(
        r#"mutation {
            addServer(input: {
                host: "news2.example.com",
                port: 563,
                tls: true,
                connections: 10,
                active: false
            }) { id }
        }"#,
    )
    .await;

    let resp = h.execute("{ servers { id host } }").await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    let servers = data["servers"].as_array().unwrap();
    assert_eq!(servers.len(), 2);
}

#[tokio::test]
async fn update_server_host() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                addServer(input: {
                    host: "old.example.com",
                    port: 119,
                    tls: false,
                    connections: 5,
                    active: false
                }) { id }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    let id = response_data(&resp)["addServer"]["id"].as_u64().unwrap();

    let resp = h
        .execute(&format!(
            r#"mutation {{
                updateServer(id: {id}, input: {{
                    host: "new.example.com",
                    port: 119,
                    tls: false,
                    connections: 5,
                    active: false
                }}) {{
                    id
                    host
                }}
            }}"#
        ))
        .await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    assert_eq!(
        data["updateServer"]["host"].as_str().unwrap(),
        "new.example.com"
    );
}

#[tokio::test]
async fn inactive_update_preserves_persisted_pipelining_capability() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                addServer(input: {
                    host: "news.example.com",
                    port: 119,
                    tls: false,
                    connections: 5,
                    active: false
                }) { id }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    let id = response_data(&resp)["addServer"]["id"].as_u64().unwrap() as u32;

    let mut persisted =
        h.db.list_servers()
            .unwrap()
            .into_iter()
            .find(|server| server.id == id)
            .unwrap();
    persisted.supports_pipelining = true;
    h.db.update_server(&persisted).unwrap();
    h.config
        .write()
        .await
        .servers
        .iter_mut()
        .find(|server| server.id == id)
        .unwrap()
        .supports_pipelining = true;

    let resp = h
        .execute(&format!(
            r#"mutation {{
                updateServer(id: {id}, input: {{
                    host: "new.example.com",
                    port: 119,
                    tls: false,
                    connections: 5,
                    active: false
                }}) {{ supportsPipelining }}
            }}"#
        ))
        .await;
    assert_no_errors(&resp);
    assert_eq!(
        response_data(&resp)["updateServer"]["supportsPipelining"].as_bool(),
        Some(true)
    );
    assert!(
        h.db.list_servers()
            .unwrap()
            .into_iter()
            .find(|server| server.id == id)
            .unwrap()
            .supports_pipelining
    );
}

#[tokio::test]
async fn update_server_connections_are_visible_in_follow_up_query() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                addServer(input: {
                    host: "news.example.com",
                    port: 119,
                    tls: false,
                    connections: 5,
                    active: false
                }) { id }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    let id = response_data(&resp)["addServer"]["id"].as_u64().unwrap();

    let resp = h
        .execute(&format!(
            r#"mutation {{
                updateServer(id: {id}, input: {{
                    host: "news.example.com",
                    port: 119,
                    tls: false,
                    connections: 20,
                    active: false
                }}) {{
                    id
                    connections
                }}
            }}"#
        ))
        .await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    assert_eq!(data["updateServer"]["connections"].as_u64().unwrap(), 20);

    let resp = h.execute("{ servers { id connections } }").await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    let server = data["servers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|server| server["id"].as_u64() == Some(id))
        .expect("updated server should be present");
    assert_eq!(server["connections"].as_u64().unwrap(), 20);
}

#[tokio::test]
async fn active_connection_reduction_waits_for_new_runtime_generation() {
    let h = TestHarness::new().await;
    let initial_port = spawn_scripted_server(vec![
        ScriptStep {
            expect_prefix: None,
            response: b"200 ready\r\n",
        },
        ScriptStep {
            expect_prefix: Some("CAPABILITIES"),
            response: b"500 unknown\r\n",
        },
        ScriptStep {
            expect_prefix: Some("QUIT"),
            response: b"205 bye\r\n",
        },
    ])
    .await;
    let corrected_port = spawn_scripted_server(vec![
        ScriptStep {
            expect_prefix: None,
            response: b"200 ready\r\n",
        },
        ScriptStep {
            expect_prefix: Some("CAPABILITIES"),
            response: b"500 unknown\r\n",
        },
        ScriptStep {
            expect_prefix: Some("QUIT"),
            response: b"205 bye\r\n",
        },
    ])
    .await;

    let response = h
        .execute(&format!(
            r#"mutation {{
                addServer(input: {{
                    host: "127.0.0.1",
                    port: {initial_port},
                    tls: false,
                    connections: 80,
                    active: true
                }}) {{ id }}
            }}"#
        ))
        .await;
    assert_no_errors(&response);
    let id = response_data(&response)["addServer"]["id"]
        .as_u64()
        .unwrap();
    assert_eq!(
        h.shared_state.nntp_runtime_activation(),
        Some(weaver_server_core::NntpRuntimeActivation {
            generation: 1,
            configured_connections: 80,
        })
    );

    let response = h
        .execute(&format!(
            r#"mutation {{
                updateServer(id: {id}, input: {{
                    host: "127.0.0.1",
                    port: {corrected_port},
                    tls: false,
                    connections: 20,
                    active: true
                }}) {{ id connections }}
            }}"#
        ))
        .await;
    assert_no_errors(&response);
    assert_eq!(
        h.shared_state.nntp_runtime_activation(),
        Some(weaver_server_core::NntpRuntimeActivation {
            generation: 2,
            configured_connections: 20,
        })
    );
}

#[tokio::test]
async fn servers_query_stays_responsive_during_update_server_persist() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                addServer(input: {
                    host: "old.example.com",
                    port: 119,
                    tls: false,
                    connections: 5,
                    active: false
                }) { id }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    let id = response_data(&resp)["addServer"]["id"].as_u64().unwrap();

    let blocker = BlockingDbOperation::new("servers.mutation.update_server.persist");
    let schema = h.schema.clone();
    let mutation = tokio::spawn(async move {
        schema
            .execute(local_request(format!(
                r#"mutation {{
                    updateServer(id: {id}, input: {{
                        host: "new.example.com",
                        port: 119,
                        tls: false,
                        connections: 5,
                        active: false
                    }}) {{
                        id
                        host
                    }}
                }}"#
            )))
            .await
    });

    blocker.wait_until_started().await;

    let resp = h.execute(r#"{ servers { id host } }"#).await;
    assert_no_errors(&resp);
    let servers = response_data(&resp)["servers"].as_array().unwrap().clone();
    let server = servers
        .iter()
        .find(|server| server["id"].as_u64() == Some(id))
        .expect("server should still be present");
    assert_eq!(server["host"].as_str().unwrap(), "old.example.com");

    blocker.release();

    let mutation = mutation.await.unwrap();
    assert_no_errors(&mutation);
    assert_eq!(
        response_data(&mutation)["updateServer"]["host"]
            .as_str()
            .unwrap(),
        "new.example.com"
    );
}

#[tokio::test]
async fn update_server_preserves_password() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                addServer(input: {
                    host: "news.example.com",
                    port: 119,
                    tls: false,
                    connections: 5,
                    username: "user",
                    password: "secret",
                    active: false
                }) { id }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    let id = response_data(&resp)["addServer"]["id"].as_u64().unwrap();

    // Update without providing password (null) — password should be preserved.
    let resp = h
        .execute(&format!(
            r#"mutation {{
                updateServer(id: {id}, input: {{
                    host: "news.example.com",
                    port: 119,
                    tls: false,
                    connections: 5,
                    username: "user",
                    active: false
                }}) {{
                    id
                }}
            }}"#
        ))
        .await;
    assert_no_errors(&resp);
}

#[tokio::test]
async fn update_server_keeps_a_username_it_is_not_given() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                addServer(input: {
                    host: "news.example.com",
                    port: 119,
                    tls: false,
                    connections: 5,
                    username: "user",
                    password: "secret",
                    active: false
                }) { id }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    let id = response_data(&resp)["addServer"]["id"].as_u64().unwrap();

    // Each update in turn, with the username it sends and the one stored after.
    for (username_field, stored) in [
        ("", Some("user")),
        ("username: null,", Some("user")),
        (r#"username: "  replaced  ","#, Some("replaced")),
        ("", Some("replaced")),
        (r#"username: "   ","#, None),
        ("", None),
    ] {
        let resp = h
            .execute(&format!(
                r#"mutation {{
                    updateServer(id: {id}, input: {{
                        host: "news.example.com",
                        port: 119,
                        tls: false,
                        connections: 5,
                        {username_field}
                        active: false
                    }}) {{ id }}
                }}"#
            ))
            .await;
        assert_no_errors(&resp);
        let resp = h
            .execute(&format!("{{ server(id: {id}) {{ username }} }}"))
            .await;
        assert_no_errors(&resp);
        assert_eq!(
            response_data(&resp)["server"]["username"].as_str(),
            stored,
            "after an update with `{username_field}`"
        );
    }
}

#[tokio::test]
async fn remove_server() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                addServer(input: {
                    host: "news.example.com",
                    port: 119,
                    tls: false,
                    connections: 5,
                    active: false
                }) { id }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    let id = response_data(&resp)["addServer"]["id"].as_u64().unwrap();

    let resp = h
        .execute(&format!(
            r#"mutation {{
                removeServer(id: {id}) {{
                    id
                }}
            }}"#
        ))
        .await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    let remaining = data["removeServer"].as_array().unwrap();
    assert!(remaining.is_empty());
}

// A removal whose request goes away once the delete has started, even while
// the delete waits for a data-used batch, finishes whole: the row, the
// settings and the data used recorder all follow, and a server with a quota
// keeps its rows until the reset, the next batch asking when they go.
#[tokio::test]
async fn remove_server_dropped_mid_delete_still_retires_its_usage() {
    use weaver_server_core::operations::UsageReading;

    let h = TestHarness::new_with_usage_recorder().await;
    let recorder = h.usage_recorder.clone().expect("harness has a recorder");
    let resp = h
        .execute(
            r#"mutation {
                addServer(input: {
                    host: "news.example.com",
                    port: 119,
                    tls: false,
                    connections: 5,
                    active: false,
                    downloadQuota: { enabled: true, limitBytes: 9000000, period: MONTHLY }
                }) { id }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    let id = response_data(&resp)["addServer"]["id"].as_u64().unwrap();
    let today = weaver_server_core::local_zone::now().date();
    recorder.prime(&UsageReading::default(), 1_000);
    recorder.note_next_expiry(None);
    assert_eq!(recorder.take(today).expire_removed_at, None);

    let blocker = BlockingDbOperation::new("servers.mutation.remove_server.persist");
    let schema = h.schema.clone();
    let mutation = tokio::spawn(async move {
        schema
            .execute(local_request(format!(
                r#"mutation {{ removeServer(id: {id}) {{ id }} }}"#
            )))
            .await
    });
    blocker.wait_until_started().await;
    // A data-used batch is being written, so the delete waits for it.
    let batch = recorder.hold_writes().await;
    mutation.abort();
    assert!(mutation.await.unwrap_err().is_cancelled());
    blocker.release();
    drop(batch);

    // The whole removal runs to its end: the row goes, and so does the
    // server from the settings the running server reads.
    let listed = || async {
        let resp = h.execute("{ servers { id } }").await;
        assert_no_errors(&resp);
        response_data(&resp)["servers"]
            .as_array()
            .unwrap()
            .iter()
            .any(|server| server["id"].as_u64() == Some(id))
    };
    while listed().await {
        tokio::task::yield_now().await;
    }
    assert!(
        !h.db
            .list_servers()
            .unwrap()
            .iter()
            .any(|server| u64::from(server.id) == id)
    );
    // The delete held the writes until the retire was done, so the next hold
    // comes after the retire.
    drop(recorder.hold_writes().await);
    assert_eq!(recorder.take(today).expire_removed_at, Some(1_000));
}

#[tokio::test]
async fn remove_nonexistent_server() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                removeServer(id: 999) {
                    id
                }
            }"#,
        )
        .await;
    assert_has_errors(&resp);
}

#[tokio::test]
async fn server_priority_ordering() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                addServer(input: {
                    host: "backup.example.com",
                    port: 119,
                    tls: false,
                    connections: 2,
                    priority: 1,
                    active: false
                }) { id priority }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    assert_eq!(
        response_data(&resp)["addServer"]["priority"]
            .as_u64()
            .unwrap(),
        1
    );

    let resp = h
        .execute(
            r#"mutation {
                addServer(input: {
                    host: "primary.example.com",
                    port: 119,
                    tls: false,
                    connections: 10,
                    priority: 0,
                    active: false
                }) { id priority }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    assert_eq!(
        response_data(&resp)["addServer"]["priority"]
            .as_u64()
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn test_connection_invalid_host() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                testConnection(input: {
                    host: "invalid.host.example",
                    port: 119,
                    tls: false,
                    connections: 1
                }) {
                    success
                    message
                }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    let result = &data["testConnection"];
    assert!(!result["success"].as_bool().unwrap());
    assert!(!result["message"].as_str().unwrap().is_empty());
}

#[tokio::test]
async fn add_active_server_invalid_host_is_rejected() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                addServer(input: {
                    host: "invalid.host.example",
                    port: 119,
                    tls: false,
                    connections: 5
                }) {
                    id
                }
            }"#,
        )
        .await;
    assert_has_errors(&resp);
}

#[tokio::test]
async fn update_active_server_invalid_host_is_rejected() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                addServer(input: {
                    host: "draft.example.com",
                    port: 119,
                    tls: false,
                    connections: 5,
                    active: false
                }) { id }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    let id = response_data(&resp)["addServer"]["id"].as_u64().unwrap();

    let resp = h
        .execute(&format!(
            r#"mutation {{
                updateServer(id: {id}, input: {{
                    host: "invalid.host.example",
                    port: 119,
                    tls: false,
                    connections: 5,
                    active: true
                }}) {{
                    id
                }}
            }}"#
        ))
        .await;
    assert_has_errors(&resp);
}

#[tokio::test]
async fn update_active_server_preserves_password_during_validation() {
    let h = TestHarness::new().await;
    let port = spawn_scripted_server(vec![
        ScriptStep {
            expect_prefix: None,
            response: b"200 ready\r\n",
        },
        ScriptStep {
            expect_prefix: Some("AUTHINFO USER"),
            response: b"381 password required\r\n",
        },
        ScriptStep {
            expect_prefix: Some("AUTHINFO PASS"),
            response: b"281 authentication accepted\r\n",
        },
        ScriptStep {
            expect_prefix: Some("CAPABILITIES"),
            response: b"500 unknown\r\n",
        },
        ScriptStep {
            expect_prefix: Some("QUIT"),
            response: b"205 bye\r\n",
        },
    ])
    .await;

    let resp = h
        .execute(&format!(
            r#"mutation {{
                addServer(input: {{
                    host: "127.0.0.1",
                    port: {port},
                    tls: false,
                    connections: 5,
                    username: "user",
                    password: "secret",
                    active: false
                }}) {{ id }}
            }}"#
        ))
        .await;
    assert_no_errors(&resp);
    let id = response_data(&resp)["addServer"]["id"].as_u64().unwrap();

    let resp = h
        .execute(&format!(
            r#"mutation {{
                updateServer(id: {id}, input: {{
                    host: "127.0.0.1",
                    port: {port},
                    tls: false,
                    connections: 5,
                    username: "user",
                    active: true
                }}) {{
                    id
                    active
                }}
            }}"#
        ))
        .await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    assert!(data["updateServer"]["active"].as_bool().unwrap());
}

#[tokio::test]
async fn add_server_active_false() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                addServer(input: {
                    host: "news.example.com",
                    port: 119,
                    tls: false,
                    connections: 5,
                    active: false
                }) {
                    id
                    active
                }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    assert!(!data["addServer"]["active"].as_bool().unwrap());
}

// Allowing posting on one server changes only its allow, needs an admin key,
// and refuses an unknown id.
#[tokio::test]
async fn set_server_posting_allowed_changes_only_the_allow() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                addServer(input: {
                    host: "news.example.com", port: 119, tls: false,
                    connections: 5, active: false, maxDownloadSpeed: 2500000
                }) { id postingAllowed }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    let added = &response_data(&resp)["addServer"];
    assert_eq!(added["postingAllowed"].as_bool(), Some(false));
    let id = added["id"].as_i64().unwrap();

    let allow = format!(
        "mutation {{ setServerPostingAllowed(id: {id}, allowed: true) {{ id postingAllowed connections maxDownloadSpeed active }} }}"
    );
    let forbidden = h.execute_as(&allow, CallerScope::Control).await;
    assert_has_errors(&forbidden);
    assert!(format!("{:?}", forbidden.errors).contains("FORBIDDEN"));

    let resp = h.execute(&allow).await;
    assert_no_errors(&resp);
    let set = &response_data(&resp)["setServerPostingAllowed"];
    assert_eq!(set["postingAllowed"].as_bool(), Some(true));
    assert_eq!(set["connections"].as_u64(), Some(5));
    assert_eq!(set["maxDownloadSpeed"].as_u64(), Some(2_500_000));
    assert_eq!(set["active"].as_bool(), Some(false));

    let resp = h.execute("{ servers { id postingAllowed } }").await;
    assert_no_errors(&resp);
    assert_eq!(
        response_data(&resp)["servers"][0]["postingAllowed"].as_bool(),
        Some(true)
    );

    let missing = h
        .execute("mutation { setServerPostingAllowed(id: 9999, allowed: true) { id } }")
        .await;
    assert_has_errors(&missing);
    assert!(format!("{:?}", missing.errors).contains("NOT_FOUND"));
}

#[tokio::test]
async fn set_server_posting_allowed_turns_posting_on_and_off() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                addServer(input: {
                    host: "news.example.com",
                    port: 119,
                    tls: false,
                    connections: 4,
                    active: false
                }) { id postingAllowed }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    let added = &response_data(&resp)["addServer"];
    let id = added["id"].as_u64().unwrap();
    assert_eq!(added["postingAllowed"].as_bool(), Some(false));

    for allowed in [true, false] {
        let resp = h
            .execute(&format!(
                "mutation {{ setServerPostingAllowed(id: {id}, allowed: {allowed}) {{ id postingAllowed }} }}"
            ))
            .await;
        assert_no_errors(&resp);
        let set = &response_data(&resp)["setServerPostingAllowed"];
        assert_eq!(set["id"].as_u64(), Some(id));
        assert_eq!(set["postingAllowed"].as_bool(), Some(allowed));
        let resp = h
            .execute(&format!("{{ server(id: {id}) {{ postingAllowed }} }}"))
            .await;
        assert_no_errors(&resp);
        assert_eq!(
            response_data(&resp)["server"]["postingAllowed"].as_bool(),
            Some(allowed)
        );
    }

    let resp = h
        .execute("mutation { setServerPostingAllowed(id: 999, allowed: true) { id } }")
        .await;
    assert_eq!(resp.errors.len(), 1);
    assert!(
        format!("{:?}", resp.errors[0].extensions()).contains("NOT_FOUND"),
        "{:?}",
        resp.errors
    );
}
