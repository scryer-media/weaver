// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::VecDeque;
use std::sync::Mutex;

use async_trait::async_trait;
use axum::body::to_bytes;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tower::ServiceExt;
use weaver_server_api::proxies::{I2pSitePage, SiteTab};
use weaver_server_api_core::auth::CallerIdentity;
use weaver_server_api_types::auth::types::NetworkRequestSecurityContext;
use weaver_server_core::Database;
use weaver_server_core::auth::repository::AuthRepositoryQueries;
use weaver_server_core::auth::{
    ApiKeyCache, BrowserSession, LoginAuthCache, SignInMethod, hash_api_key,
};
use weaver_server_core::persistence::i2p::{
    BrowsingBind, BrowsingSettings, BrowsingStore, MAX_SITE_ICON_BYTES, SiteIcon, SiteIconKind,
    UnixSeconds,
};
use weaver_server_core::proxies::browsing_proxy::{Sites, Slots, TunnelStream, Unopened};
use weaver_server_core::security::{CallerScope, RuntimeSecurityConfig};

use super::*;
use crate::http::SessionToken;
use crate::http::cors_layer;

pub(in crate::http) const HOST: &str = "tracker.i2p";
const COOKIE: &str = "weaver_session=fixture-i2p-site";
const WEAVER: &str = "weaver.lan:9090";

// A site inside the process: gives each stream the next answer, and records
// what was asked of it and of whom.
#[derive(Default)]
struct Site {
    answers: Mutex<VecDeque<Vec<u8>>>,
    opened: Mutex<Vec<(String, u16)>>,
    asked: Arc<Mutex<Vec<String>>>,
    // Run as the next stream is opened.
    opening: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    // Why the next stream is not opened.
    refuses: Mutex<Option<Unopened>>,
    // It takes what is asked, and never answers.
    silent: Mutex<bool>,
}

#[async_trait]
impl Sites for Site {
    async fn open(&self, host: &str, port: u16) -> Result<Box<dyn TunnelStream>, Unopened> {
        if let Some(opening) = self.opening.lock().unwrap().take() {
            opening();
        }
        self.opened.lock().unwrap().push((host.to_owned(), port));
        if let Some(refused) = self.refuses.lock().unwrap().take() {
            return Err(refused);
        }
        let silent = *self.silent.lock().unwrap();
        let answer = self.answers.lock().unwrap().pop_front();
        let answer = if silent { Vec::new() } else { answer.unwrap() };
        let asked = Arc::clone(&self.asked);
        let (ours, mut theirs) = tokio::io::duplex(64 * 1024);
        tokio::spawn(async move {
            let mut request = Vec::new();
            while !whole(&request) {
                if theirs.read_buf(&mut request).await.unwrap() == 0 {
                    return;
                }
            }
            asked
                .lock()
                .unwrap()
                .push(String::from_utf8(request).unwrap());
            if silent {
                std::future::pending::<()>().await;
            }
            // Cut small, as nothing says where a chunk ends.
            let cut = 7.max(answer.len() / 64);
            for part in answer.chunks(cut) {
                if theirs.write_all(part).await.is_err() {
                    return;
                }
            }
        });
        Ok(Box::new(ours))
    }
}

fn whole(request: &[u8]) -> bool {
    let Ok(text) = std::str::from_utf8(request) else {
        return false;
    };
    let Some((head, body)) = text.split_once("\r\n\r\n") else {
        return false;
    };
    let length = head.lines().find_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.eq_ignore_ascii_case("content-length")
            .then(|| value.trim().parse::<usize>().unwrap())
    });
    body.len() >= length.unwrap_or(0)
}

pub(in crate::http) struct Bench {
    db: Database,
    passes: I2pSitePasses,
    site: Arc<Site>,
    sites: I2pSites,
    app: Router,
    pass: String,
}

fn token_hash(token: &str) -> String {
    let hash = hash_api_key(token);
    hash.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn holder(identity: CallerIdentity) -> PassHolder {
    let mut headers = HeaderMap::new();
    headers.insert(header::HOST, WEAVER.parse().unwrap());
    headers.insert(header::COOKIE, COOKIE.parse().unwrap());
    PassHolder {
        identity,
        scope: CallerScope::Admin,
        evidence: NetworkRequestSecurityContext {
            peer: Some("192.0.2.7:50000".parse().unwrap()),
            headers,
        },
    }
}

async fn browse(db: &Database, enabled: bool) {
    BrowsingStore::new(db.datastore())
        .save_settings(&BrowsingSettings {
            enabled,
            bind: BrowsingBind::Loopback,
            ..BrowsingSettings::default()
        })
        .await
        .unwrap();
}

// The session that holds the bench's pass.
pub(in crate::http) fn identity() -> CallerIdentity {
    CallerIdentity::Jwt(hash_api_key(COOKIE.split_once('=').unwrap().1))
}

async fn bench() -> Bench {
    bench_over(I2pSitePasses::default()).await
}

pub(in crate::http) async fn bench_over(passes: I2pSitePasses) -> Bench {
    bench_with(passes, || None).await
}

// `library` is what the web's build has of it.
async fn bench_with(passes: I2pSitePasses, library: Library) -> Bench {
    let db = Database::open_in_memory().unwrap();
    browse(&db, true).await;
    let now = Timestamp::now().as_second();
    let token = COOKIE.split_once('=').unwrap().1;
    db.create_browser_session(&BrowserSession {
        token_hash: token_hash(token),
        csrf_verifier: "fixture-csrf".to_owned(),
        origin: format!("http://{WEAVER}"),
        client_ip: None,
        remembered: false,
        created_at: now,
        expires_at: now + 3_600,
        revoked_at: None,
        sign_in: SignInMethod::Password,
    })
    .unwrap();
    let security = Arc::new(RuntimeSecurityConfig::default());
    security.apply_stored_access_policy_revision(None, None, false);
    let auth = RequestAuthContext {
        db: db.clone(),
        auth_cache: LoginAuthCache::default(),
        api_key_cache: ApiKeyCache::default(),
        session_token: SessionToken(Arc::new("process".to_owned())),
        security,
        oauth: Default::default(),
    };
    let scripts = SiteScripts::On;
    let pass = passes
        .give(HOST, SiteTab::default(), holder(identity()), scripts)
        .unwrap();
    let site = Arc::new(Site::default());
    let reach = Reach::new(site.clone(), Slots::default());
    let sites = I2pSites::new(move || Some(reach.clone()), library);
    let app = routes(sites.clone())
        .layer(Extension(auth))
        .layer(Extension(passes.clone()))
        .layer(Extension(BaseUrl(Arc::new("/base".to_owned()))));
    Bench {
        db,
        passes,
        site,
        sites,
        app,
        pass,
    }
}

pub(in crate::http) struct Shown {
    pub(in crate::http) status: StatusCode,
    pub(in crate::http) headers: HeaderMap,
    pub(in crate::http) body: String,
}

impl Bench {
    // As the web is let in again once the site's scripts are set.
    async fn set_scripts(&mut self, scripts: SiteScripts) {
        self.passes.end_site(HOST);
        self.refused_as_wrong().await;
        let given = self
            .passes
            .give(HOST, SiteTab::default(), holder(identity()), scripts);
        self.pass = given.unwrap();
    }

    async fn refused_as_wrong(&self) {
        let before = self.opened();
        for pass in [self.pass.as_str(), "wrong"] {
            let uri = format!("{SITES}{pass}/{HOST}/");
            let shown = self.send(Request::get(uri), "").await;
            assert_eq!(shown.status, StatusCode::NOT_FOUND, "{pass}");
            assert_eq!(shown.body, "", "{pass}");
        }
        assert_eq!(self.opened(), before);
    }

    pub(in crate::http) fn root(&self) -> String {
        format!("/base{SITES}{}/{HOST}", self.pass)
    }

    pub(in crate::http) fn opened(&self) -> usize {
        self.site.opened.lock().unwrap().len()
    }

    async fn send(&self, request: axum::http::request::Builder, body: &str) -> Shown {
        let request = request
            .header(header::HOST, WEAVER)
            .body(Body::from(body.to_owned()))
            .unwrap();
        let answer = self.app.clone().oneshot(request).await.unwrap();
        let (status, headers) = (answer.status(), answer.headers().clone());
        let body = to_bytes(answer.into_body(), usize::MAX).await.unwrap();
        Shown {
            status,
            headers,
            body: String::from_utf8(body.into()).unwrap(),
        }
    }

    // The page at `path`, which the site answers with `head` and `body`.
    pub(in crate::http) async fn get(&self, path: &str, head: &str, body: &str) -> Shown {
        self.answer(head, body.as_bytes());
        let uri = format!("{SITES}{}/{HOST}{path}", self.pass);
        self.send(Request::get(uri), "").await
    }

    // What Weaver answers with at `path` of the site, itself.
    pub(in crate::http) async fn own(&self, path: &str) -> Shown {
        let before = self.opened();
        let uri = format!("{SITES}{}/{HOST}{path}", self.pass);
        let shown = self.send(Request::get(uri), "").await;
        assert_eq!(self.opened(), before, "{path}");
        shown
    }

    fn answer(&self, head: &str, body: &[u8]) {
        let length = body.len();
        let head =
            format!("HTTP/1.1 {head}\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n");
        let answer = [head.as_bytes(), body].concat();
        self.site.answers.lock().unwrap().push_back(answer);
    }

    // The answer at `path`, its body unread, to a browser that takes any
    // coding.
    async fn packed(&self, path: &str, head: &str, body: &[u8]) -> Response {
        self.answer(head, body);
        let request = Request::get(format!("{SITES}{}/{HOST}{path}", self.pass))
            .header(header::HOST, WEAVER)
            .header(header::ACCEPT_ENCODING, "gzip, deflate, br, zstd")
            .body(Body::empty());
        self.app.clone().oneshot(request.unwrap()).await.unwrap()
    }

    // Refused as any pass that is not right is, with nothing dialled.
    async fn refused(&self, uri: String) {
        let shown = self.send(Request::get(&uri), "").await;
        assert_eq!(shown.status, StatusCode::NOT_FOUND, "{uri}");
        assert_eq!(shown.body, "", "{uri}");
        assert_eq!(self.opened(), 0, "{uri}");
    }
}

#[tokio::test]
async fn a_page_loads_and_links_through_weaver_alone() {
    let bench = bench().await;
    let page = r##"<base href="http://elsewhere.i2p/"><link rel=stylesheet href="style.css" integrity="sha256-x">
<a href="/top?a=1&amp;b=2#c" ping="/p">t</a><a href="next">n</a><a href="#here">h</a>
<a href="http://other.i2p/x?y">o</a><a href="https://example.com/">c</a>
<a href="magnet:?xt=urn:btih:00">m</a><img src="http://other.i2p/i.png" srcset="a.png 1x, /b.png 2x">
<form action="login" method=post></form><form action="//other.i2p/f"></form>
<object data="o.bin"></object><p data="kept" style="background:url('/p.png')">
<meta http-equiv=refresh content="5; url=/later"><meta http-equiv="Content-Security-Policy" content="x">
<style>@import "i.css"; b{background:url(http://example.com/t.gif)}</style><script>"/kept"</script>"##;
    let shown = bench
        .get("/dir/index", "200 OK\r\nContent-Type: text/html", page)
        .await;
    assert_eq!(shown.status, StatusCode::OK, "{}", shown.body);
    assert_eq!(*bench.site.opened.lock().unwrap(), [(HOST.to_owned(), 80)]);
    let root = bench.root();
    for held in [
        format!(r#"href="{root}/dir/style.css""#),
        format!(r#"href="{root}/top?a=1&amp;b=2#c""#),
        format!(r#"href="{root}/dir/next""#),
        r##"href="#here""##.to_owned(),
        format!(r#"href="{root}/.weaver-leave/other.i2p/x?y""#),
        r#"<a href="about:blank#blocked">c<"#.to_owned(),
        format!(r#"<a href="{root}/.weaver-add?magnet%3A%3Fxt%3Durn%3Abtih%3A00">m<"#),
        r#"src="about:blank#blocked""#.to_owned(),
        format!(r#"srcset="{root}/dir/a.png 1x, {root}/b.png 2x""#),
        format!(r#"action="{root}/dir/login""#),
        format!(r#"action="{root}/.weaver-leave/other.i2p/f""#),
        format!(r#"<object data="{root}/.weaver-frame/dir/o.bin""#),
        r#"<p data="kept""#.to_owned(),
        format!("background:url(&quot;{root}/p.png&quot;)"),
        format!(r#"content="5; url={root}/later""#),
        format!(r#"@import "{root}/dir/i.css""#),
        r#"b{background:url("about:blank#blocked")}"#.to_owned(),
        r#"<script>"/kept"</script>"#.to_owned(),
    ] {
        assert!(shown.body.contains(&held), "{held}\n{}", shown.body);
    }
    for gone in [
        "<base",
        "integrity",
        "ping=",
        "Content-Security",
        "example.com",
    ] {
        assert!(!shown.body.contains(gone), "{gone}\n{}", shown.body);
    }
}

#[tokio::test]
async fn a_style_sheet_loads_through_weaver_alone() {
    let bench = bench().await;
    let sheet = r#"/* url(/c.png) */ @import url("a.css"); a{b:url( '\2f d.png' );c:"url(x)"}
i{d:url(data:image/png;base64,AA==);e:URL(//example.com/f)} curl(g) @import 'h.css' screen;u{v:url(#w)}"#;
    let shown = bench
        .get("/css/s.css", "200 OK\r\nContent-Type: text/css", sheet)
        .await;
    let root = bench.root();
    assert_eq!(
        shown.body,
        format!(
            "/* url(/c.png) */ @import url(\"{root}/css/a.css\"); \
             a{{b:url(\"{root}/d.png\");c:\"url(x)\"}}\n\
             i{{d:url(data:image/png;base64,AA==);e:url(\"about:blank#blocked\")}} \
             curl(g) @import \"{root}/css/h.css\" screen;u{{v:url(\"#w\")}}"
        )
    );
}

#[tokio::test]
async fn a_site_signs_in_with_cookies_only_weaver_holds() {
    let bench = bench().await;
    bench.answer(
        "302 Found\r\nSet-Cookie: sid=secret; Path=/; HttpOnly; Secure\r\n\
         Set-Cookie: deep=1; Path=/deep\r\nLocation: http://tracker.i2p/home",
        b"",
    );
    let uri = format!("{SITES}{}/{HOST}/login?next=1", bench.pass);
    let request = Request::post(uri)
        .header(header::COOKIE, COOKIE)
        .header(header::AUTHORIZATION, "Bearer key")
        .header("x-api-key", "key")
        .header("x-csrf-token", "token")
        .header(header::ORIGIN, "null")
        .header(header::REFERER, "http://weaver.lan/secret")
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .header(header::CONTENT_LENGTH, "7");
    let shown = bench.send(request, "u=1&p=2").await;
    assert_eq!(shown.status, StatusCode::FOUND);
    assert_eq!(
        shown.headers[header::LOCATION],
        format!("{}/home", bench.root())
    );
    assert!(!shown.headers.contains_key(header::SET_COOKIE));

    bench
        .get("/home", "200 OK\r\nSet-Cookie: sid=; Max-Age=0; Path=/", "")
        .await;
    bench.get("/home", "200 OK", "").await;
    let asked: Vec<String> = bench
        .site
        .asked
        .lock()
        .unwrap()
        .iter()
        .map(|asked| asked.to_ascii_lowercase())
        .collect();
    let [login, home, after] = asked.as_slice() else {
        panic!("{asked:?}")
    };
    assert!(
        login.starts_with("post /login?next=1 http/1.1\r\n"),
        "{login}"
    );
    assert!(login.ends_with("\r\n\r\nu=1&p=2"), "{login}");
    for held in [
        "\r\nhost: tracker.i2p\r\n",
        "\r\norigin: http://tracker.i2p\r\n",
        "\r\nreferer: http://tracker.i2p/\r\n",
        "\r\naccept-encoding: identity\r\n",
    ] {
        assert!(login.contains(held), "{held:?}\n{login}");
    }
    for asked in &asked {
        for gone in ["fixture", "weaver", "bearer", "x-api-key", "x-csrf", "null"] {
            assert!(!asked.contains(gone), "{gone}\n{asked}");
        }
    }
    assert!(home.contains("\r\ncookie: sid=secret\r\n"), "{home}");
    assert!(
        !home.contains("origin:") && !home.contains("referer:"),
        "{home}"
    );
    assert!(!after.contains("cookie:"), "{after}");
}

fn policy_on(site: &str) -> String {
    format!(
        "sandbox allow-scripts allow-forms allow-downloads; \
         default-src {site} 'unsafe-inline' 'unsafe-eval' data: blob:; \
         connect-src {site}; frame-src {site}; child-src {site}; worker-src {site}; \
         object-src 'none'; webrtc 'block'; \
         form-action {site}; frame-ancestors 'self'; base-uri 'none'"
    )
}

fn policy_off(site: &str) -> String {
    format!(
        "sandbox allow-forms allow-downloads; \
         default-src {site} data: blob:; script-src 'none'; \
         style-src {site} 'unsafe-inline'; \
         connect-src {site}; frame-src {site}; child-src {site}; worker-src {site}; \
         object-src 'none'; webrtc 'block'; \
         form-action {site}; frame-ancestors 'self'; base-uri 'none'"
    )
}

#[tokio::test]
async fn an_answer_is_held_to_its_site() {
    let bench = bench().await;
    let shown = bench
        .get(
            "/",
            "200 OK\r\nContent-Type: text/plain\r\nContent-Security-Policy: default-src *\r\n\
             X-Frame-Options: DENY\r\nStrict-Transport-Security: max-age=1\r\n\
             Access-Control-Allow-Origin: *\r\nRefresh: 1; url=https://example.com/",
            "text",
        )
        .await;
    let site = format!("http://{WEAVER}{}/", bench.root());
    let one = |name: HeaderName| {
        let mut given = shown.headers.get_all(&name).iter();
        let value = given.next().unwrap().to_str().unwrap().to_owned();
        assert!(given.next().is_none(), "{name}");
        value
    };
    assert_eq!(one(header::CONTENT_SECURITY_POLICY), policy_on(&site));
    assert_eq!(one(header::X_FRAME_OPTIONS), "SAMEORIGIN");
    assert_eq!(one(header::X_CONTENT_TYPE_OPTIONS), "nosniff");
    assert_eq!(one(header::REFERRER_POLICY), "no-referrer");
    assert_eq!(one(header::CACHE_CONTROL), "private");
    assert_eq!(one(header::ACCESS_CONTROL_ALLOW_ORIGIN), "null");
    assert_eq!(one(REFRESH), "1; url=about:blank#blocked");
    assert!(
        !shown
            .headers
            .contains_key(header::STRICT_TRANSPORT_SECURITY)
    );
    assert_eq!(shown.body, "text");
}

#[tokio::test]
async fn a_hint_of_another_host_does_not_reach_the_browser() {
    let bench = bench().await;
    let hints: String = [
        "dns-prefetch",
        "preconnect",
        "prefetch",
        "prerender",
        "modulepreload",
        "icon PreConnect",
        "pre&#99;onnect",
    ]
    .iter()
    .flat_map(|rel| {
        ["//example.com", "https://example.com/a", "http://other.i2p"]
            .map(|to| format!(r#"<link rel="{rel}" href="{to}">"#))
    })
    .collect();
    let page = format!(r#"{hints}<link rel=prefetch href="/next"><p>end"#);
    let head = "200 OK\r\nContent-Type: text/html\r\n\
                Link: <https://example.com>; rel=preconnect\r\n\
                Link: <//other.i2p>; rel=dns-prefetch, </a.css>; rel=preload";
    let shown = bench.get("/", head, &page).await;
    let root = bench.root();
    assert_eq!(
        shown.body,
        format!(r#"<link rel=prefetch href="{root}/next"><p>end"#)
    );
    assert!(!shown.headers.contains_key(header::LINK));
}

#[tokio::test]
async fn a_page_refreshes_to_its_own_site_alone() {
    let bench = bench().await;
    let root = bench.root();
    for (given, held) in [
        ("5", "5".to_owned()),
        ("5; url=", "5".to_owned()),
        ("0;url=/a", format!("0; url={root}/a")),
        ("0 /a", format!("0; url={root}/a")),
        ("0 , URL = '/a' b", format!("0; url={root}/a")),
        ("0;/a?url=b", format!("0; url={root}/a?url=b")),
        (
            "0;url=http://other.i2p/a",
            format!("0; url={root}/{LEAVE}/other.i2p/a"),
        ),
        (
            "0;http://example.com/",
            format!("0; url={}", address::BLOCKED),
        ),
        (
            "0 http://example.com/",
            format!("0; url={}", address::BLOCKED),
        ),
        (
            " 0 url=http://example.com/;a",
            format!("0; url={}", address::BLOCKED),
        ),
        (
            "0;url='http://example.com/'a",
            format!("0; url={}", address::BLOCKED),
        ),
    ] {
        let page = format!(r#"<meta http-equiv=refresh content="{given}">"#);
        let head = format!("200 OK\r\nContent-Type: text/html\r\nRefresh: {given}");
        let shown = bench.get("/", &head, &page).await;
        assert_eq!(shown.headers[REFRESH], held, "{given}");
        assert_eq!(
            shown.body,
            format!(r#"<meta http-equiv=refresh content="{held}">"#),
            "{given}"
        );
    }
}

#[test]
fn a_torrent_file_is_told_by_its_type_or_its_name_and_opening() {
    for (content_type, path, opening, kind) in [
        ("application/x-bittorrent", "/a", "", Kind::Torrent),
        ("Application/X-BitTorrent; a=b", "/a", "", Kind::Torrent),
        (
            "application/octet-stream",
            "/a.torrent",
            "d8",
            Kind::Torrent,
        ),
        ("text/html", "/dir/a.TORRENT", "d8", Kind::Torrent),
        ("", "/a.torrent", "d8", Kind::Torrent),
        // One to sign in on, in its place.
        ("text/html", "/a.torrent", "<!", Kind::Page),
        ("text/plain", "/a.torrent", "d", Kind::Other),
        ("text/plain", "/a.torrent", "de", Kind::Other),
        ("text/plain", "/a.torrent/b", "d8", Kind::Other),
        ("text/plain", "/torrent", "d8", Kind::Other),
        ("text/css", "/a.css", "", Kind::Style),
    ] {
        let told = Kind::of(content_type, path, opening.as_bytes());
        assert_eq!(told, kind, "{content_type} {path} {opening}");
    }
}

#[tokio::test]
async fn a_torrent_file_larger_than_an_add_takes_is_refused() {
    let read = |parts: &'static [&'static str]| {
        let parts = parts.iter().map(|part| Ok::<_, Unreadable>(*part));
        torrent_file(Body::from_stream(stream::iter(parts)), 8)
    };
    assert!(matches!(read(&["d4:in", "foe"]).await, Ok(whole) if whole == b"d4:infoe"));
    let over = read(&["d4:in", "fo", "ee"]).await;
    assert!(matches!(over, Err(Failed::TorrentTooLarge)));

    // One that says so is not read at all.
    let bench = bench().await;
    let head = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/x-bittorrent\r\n\
         Content-Length: {}\r\n\r\nd4:info",
        MAX_TORRENT_FILE_BYTES + 1
    );
    bench.site.answers.lock().unwrap().push_back(head.into());
    let uri = format!("{SITES}{}/{HOST}/a", bench.pass);
    let shown = bench.send(Request::get(uri), "").await;
    assert_eq!(shown.status, StatusCode::BAD_GATEWAY);
    assert_eq!(shown.headers[header::CACHE_CONTROL], "no-store");
    assert!(!shown.body.contains("d4:"), "{}", shown.body);
}

#[test]
fn a_magnet_link_is_given_to_weaver_where_it_is_followed() {
    let address = Address::new("/base", "pass", HOST, "/", Place::Site).unwrap();
    let link = "magnet:?xt=urn:btih:00&dn=a%20b+c&tr=http://t.i2p/a?b=%26";
    let given = address.map(link, Use::Go).unwrap();
    let query = given
        .strip_prefix(&format!("{}/{ADD}?", address.root()))
        .unwrap();
    assert!(!query.contains(['&', '=', '?', '/', ':', '+']), "{query}");
    assert_eq!(address::link(query).as_deref(), Some(link));
    assert_eq!(address::link(""), None);

    let blocked = Some(address::BLOCKED.to_owned());
    assert_eq!(address.map(link, Use::Load), blocked);
    assert_eq!(address.map(link, Use::Frame), blocked);
    let long = format!("{link}{}", "a".repeat(32 * 1024));
    assert_eq!(address.map(&long, Use::Go), blocked);
}

#[test]
fn a_browser_keeps_of_an_answer_what_its_site_lets_it() {
    let tag = ("etag", "\"a\"");
    let changed = ("last-modified", "Mon, 01 Jan 2024 00:00:00 GMT");
    let expires = ("expires", "Tue, 02 Jan 2024 00:00:00 GMT");
    let of = |kind, method: Method, status, site: &[(&'static str, &str)]| {
        let mut given = HeaderMap::new();
        for (name, value) in site {
            given.append(*name, value.parse().unwrap());
        }
        let mut kept: Vec<(String, String)> = caching::headers(kind, &method, status, &given)
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_str().unwrap().to_owned()))
            .collect();
        assert_eq!(kept.remove(0).0, "cache-control");
        let control = caching::headers(kind, &method, status, &given)[header::CACHE_CONTROL]
            .to_str()
            .unwrap()
            .to_owned();
        let kept: Vec<String> = kept.into_iter().map(|(name, _)| name).collect();
        (control, kept.join(" "))
    };
    let ok = StatusCode::OK;
    let control = |given: &str| {
        let site = [("cache-control", given)];
        of(Kind::Other, Method::GET, ok, &site).0
    };
    for (given, kept) in [
        ("max-age=60", "private, max-age=60"),
        ("public", "private"),
        (
            "Public, max-age=60, immutable",
            "private, max-age=60, immutable",
        ),
        ("private=\"a, b\", max-age=1", "private, max-age=1"),
        ("no-cache=\"a, b\"", "private, no-cache=\"a, b\""),
        ("no-cache, No-Store", "private, no-cache, No-Store"),
        ("public, no-store", "private, no-store"),
        ("", "private"),
    ] {
        assert_eq!(control(given), kept, "{given}");
    }
    let split = [("cache-control", "public"), ("cache-control", "max-age=5")];
    assert_eq!(
        of(Kind::Other, Method::GET, ok, &split).0,
        "private, max-age=5"
    );
    // What varies by a cookie is asked about each time: Weaver has them.
    for (vary, kept) in [
        ("Cookie", "private, max-age=5, no-cache"),
        ("Accept, cOOKIE", "private, max-age=5, no-cache"),
        ("*", "private, max-age=5, no-cache"),
        ("Accept-Encoding", "private, max-age=5"),
        ("X-Cookie", "private, max-age=5"),
    ] {
        let site = [("vary", vary), ("cache-control", "max-age=5")];
        assert_eq!(
            of(Kind::Other, Method::GET, ok, &site),
            (kept.to_owned(), "vary".to_owned()),
            "{vary}"
        );
    }
    let split = [("vary", "Accept"), ("vary", "Cookie")];
    assert_eq!(
        of(Kind::Style, Method::GET, ok, &split).0,
        "private, no-cache"
    );
    let said = [("vary", "Cookie"), ("cache-control", "No-Cache")];
    assert_eq!(
        of(Kind::Other, Method::GET, ok, &said).0,
        "private, No-Cache"
    );
    // As is an old site's word for it, where it has no cache control.
    let old = ("pragma", "No-Cache");
    assert_eq!(
        of(Kind::Other, Method::GET, ok, &[old]).0,
        "private, no-cache"
    );
    assert_eq!(
        of(
            Kind::Other,
            Method::GET,
            ok,
            &[old, ("cache-control", "max-age=5")]
        )
        .0,
        "private, max-age=5"
    );

    let all = [tag, changed, expires];
    let kept = |kept: &str| ("private".to_owned(), kept.to_owned());
    let every = kept("expires last-modified etag");
    for status in [ok, StatusCode::PARTIAL_CONTENT, StatusCode::NOT_MODIFIED] {
        assert_eq!(of(Kind::Other, Method::GET, status, &all), every);
    }
    // A sheet is not the one its tag is of.
    assert_eq!(
        of(Kind::Style, Method::GET, ok, &all),
        kept("expires last-modified")
    );
    let none = ("no-store".to_owned(), String::new());
    assert_eq!(of(Kind::Page, Method::GET, ok, &all), none);
    assert_eq!(of(Kind::Other, Method::POST, ok, &all), none);
    for status in [StatusCode::NOT_FOUND, StatusCode::FOUND] {
        assert_eq!(of(Kind::Other, Method::GET, status, &all), none);
    }
}

#[tokio::test]
async fn a_file_a_browser_has_is_asked_about_and_not_sent_again() {
    let bench = bench().await;
    let head =
        "200 OK\r\nContent-Type: image/png\r\nETag: \"a\"\r\nCache-Control: public, max-age=9";
    let shown = bench.get("/a.png", head, "png").await;
    assert_eq!(shown.headers[header::CACHE_CONTROL], "private, max-age=9");
    assert_eq!(shown.headers[header::ETAG], "\"a\"");

    let answer = "HTTP/1.1 304 Not Modified\r\nETag: \"a\"\r\nCache-Control: max-age=9\r\n\r\n";
    bench.site.answers.lock().unwrap().push_back(answer.into());
    let since = "Mon, 01 Jan 2024 00:00:00 GMT";
    let request = Request::get(format!("{SITES}{}/{HOST}/a.png", bench.pass))
        .header(header::IF_NONE_MATCH, "\"a\"")
        .header(header::IF_MODIFIED_SINCE, since);
    let shown = bench.send(request, "").await;
    assert_eq!(shown.status, StatusCode::NOT_MODIFIED);
    assert_eq!(shown.headers[header::CACHE_CONTROL], "private, max-age=9");
    assert_eq!(shown.headers[header::ETAG], "\"a\"");
    assert_eq!(shown.body, "");
    let asked = bench.site.asked.lock().unwrap()[1].to_ascii_lowercase();
    assert!(asked.contains("\r\nif-none-match: \"a\"\r\n"), "{asked}");
    let since = since.to_ascii_lowercase();
    let since = format!("\r\nif-modified-since: {since}\r\n");
    assert!(asked.contains(&since), "{asked}");

    let page = bench
        .get("/", "200 OK\r\nContent-Type: text/html\r\nETag: \"p\"", "p")
        .await;
    assert_eq!(page.headers[header::CACHE_CONTROL], "no-store");
    assert!(!page.headers.contains_key(header::ETAG));
}

#[tokio::test]
async fn another_site_is_left_for_without_being_asked() {
    let bench = bench().await;
    let root = format!("{SITES}{}/{HOST}/{LEAVE}", bench.pass);
    let shown = bench
        .send(Request::get(format!("{root}/other.i2p/a?b=%3C/script")), "")
        .await;
    assert_eq!(shown.status, StatusCode::OK, "{}", shown.body);
    assert!(
        shown.body.contains(
            r#"postMessage({"kind":"leave","host":"other.i2p","path":"/a?b=%3C/script"}, "*")"#
        ),
        "{}",
        shown.body
    );
    assert!(shown.headers.contains_key(header::CONTENT_SECURITY_POLICY));
    let shown = bench
        .send(Request::get(format!("{root}/example.com/")), "")
        .await;
    assert_eq!(shown.status, StatusCode::NOT_FOUND);
    assert_eq!(bench.opened(), 0);
}

#[tokio::test]
async fn a_site_is_not_shown_as_a_page_of_its_own() {
    let bench = bench().await;
    let uri = format!("{SITES}{}/{HOST}/a", bench.pass);
    let top = Request::get(&uri).header("sec-fetch-dest", "document");
    let shown = bench.send(top, "").await;
    assert_eq!(shown.status, StatusCode::FORBIDDEN);
    assert_eq!(bench.opened(), 0);
    // In the frame, and what a framed page loads, it is.
    for dest in ["iframe", "image", "empty"] {
        bench.answer("200 OK\r\nContent-Type: text/plain", b"a");
        let framed = Request::get(&uri).header("sec-fetch-dest", dest);
        assert_eq!(
            bench.send(framed, "").await.status,
            StatusCode::OK,
            "{dest}"
        );
    }
}

const HTML: &str = "200 OK\r\nContent-Type: text/html";

impl Bench {
    // The page the web is told the frame is on.
    fn at(&self) -> Option<String> {
        self.page()?.at
    }

    fn page(&self) -> Option<I2pSitePage> {
        let tab = SiteTab::default();
        self.passes.page(&identity(), CallerScope::Admin, HOST, tab)
    }

    // How many pages the frame set out for.
    fn turns(&self) -> u64 {
        let tab = SiteTab::default();
        let turns = self
            .passes
            .follow(&identity(), CallerScope::Admin, HOST, tab);
        turns.unwrap().borrow().transitions
    }

    // As `get`, with a header of the browser's.
    async fn get_as(&self, path: &str, name: &str, value: &str, head: &str) -> Shown {
        self.answer(head, b"<p>");
        let uri = format!("{SITES}{}/{HOST}{path}", self.pass);
        self.send(Request::get(uri).header(name, value), "").await
    }
}

#[tokio::test]
async fn the_page_a_frame_is_on_is_the_last_it_was_given() {
    let bench = bench().await;
    assert_eq!(bench.at(), None);
    bench.get("/a?b=%20c", HTML, "<p>").await;
    assert_eq!(bench.at().as_deref(), Some("/a?b=%20c"));
    // One that says it is missing is shown as well.
    let missing = "404 Not Found\r\nContent-Type: text/html";
    bench.get("/missing", missing, "<p>").await;
    assert_eq!(bench.at().as_deref(), Some("/missing"));
    // What sends the frame on is not where it ends up.
    let away = "302 Found\r\nContent-Type: text/html\r\nLocation: /b";
    let sent = bench.get("/", away, "<p>").await;
    assert_eq!(bench.at().as_deref(), Some("/missing"));
    let root = format!("/base{SITES}{}/{HOST}", bench.pass);
    let to = sent.headers[header::LOCATION].to_str().unwrap();
    bench
        .get(to.strip_prefix(&root).unwrap(), HTML, "<p>")
        .await;
    assert_eq!(bench.at().as_deref(), Some("/b"));

    let longest = format!("/{}", "a".repeat(2047));
    bench.get(&longest, HTML, "<p>").await;
    assert_eq!(bench.at().as_deref(), Some(longest.as_str()));
    bench.get(&format!("{longest}a"), HTML, "<p>").await;
    assert_eq!(bench.at().as_deref(), Some(longest.as_str()));

    // It is told to the session that has the pass, in its scope.
    let tab = SiteTab::default();
    let page = |identity, scope, host| bench.passes.page(&identity, scope, host, tab);
    let other = CallerIdentity::Jwt([7; 32]);
    assert_eq!(page(other, CallerScope::Admin, HOST), None);
    assert_eq!(page(identity(), CallerScope::Control, HOST), None);
    assert_eq!(page(identity(), CallerScope::Admin, "other.i2p"), None);
}

#[tokio::test]
async fn what_a_page_loads_is_not_the_page_a_frame_is_on() {
    let bench = bench().await;
    bench.get("/on", HTML, "<p>").await;
    let on = Some("/on".to_owned());
    for (path, head) in [
        ("/s", "200 OK\r\nContent-Type: text/css"),
        ("/i", "200 OK\r\nContent-Type: image/png"),
        (
            "/f",
            "200 OK\r\nContent-Type: text/html\r\nContent-Disposition: attachment; filename=f",
        ),
        ("/.weaver-frame/n", HTML),
        ("/.weaver-frame/.weaver-frame/n", HTML),
    ] {
        let shown = bench.get(path, head, "a").await;
        assert_eq!(shown.status, StatusCode::OK, "{path}");
        assert_eq!(bench.at(), on, "{path}");
    }
    // A page all the same, but asked for by a script or as an image.
    for (name, value) in [
        ("sec-fetch-dest", "empty"),
        ("sec-fetch-dest", "image"),
        ("accept", "image/png,*/*;q=0.5"),
        ("accept", "*/*"),
    ] {
        let shown = bench.get_as("/x", name, value, HTML).await;
        assert_eq!(shown.status, StatusCode::OK, "{value}");
        assert_eq!(bench.at(), on, "{value}");
    }
    let uri = format!("{SITES}{}/{HOST}/form", bench.pass);
    bench.answer(HTML, b"<p>");
    let posted = bench.send(Request::post(uri), "a=b").await;
    assert_eq!(posted.status, StatusCode::OK);
    assert_eq!(bench.at(), on);

    for (n, (name, value)) in [
        ("sec-fetch-dest", "iframe"),
        ("sec-fetch-dest", "frame"),
        ("accept", "text/html,*/*;q=0.8"),
    ]
    .into_iter()
    .enumerate()
    {
        let path = format!("/{n}");
        bench.get_as(&path, name, value, HTML).await;
        assert_eq!(bench.at(), Some(path), "{value}");
    }
}

#[tokio::test]
async fn a_frame_sets_out_as_it_asks_for_a_page() {
    let bench = bench().await;
    assert_eq!(bench.turns(), 0);
    let mut turns = 0;
    // What neither shows a page nor turns to one.
    for (path, dest) in [
        ("/.weaver-frame/n", "iframe"),
        ("/s", "empty"),
        ("/s", "image"),
        ("/s", "style"),
    ] {
        bench.get_as(path, "sec-fetch-dest", dest, HTML).await;
        assert_eq!(bench.turns(), turns, "{path} {dest}");
    }
    bench.get_as("/a", "sec-fetch-dest", "iframe", HTML).await;
    turns += 1;
    assert_eq!(bench.turns(), turns);
    // A form is one too, though its answer is not where the frame is.
    let uri = format!("{SITES}{}/{HOST}/form", bench.pass);
    bench.answer(HTML, b"<p>");
    bench.send(Request::post(&uri), "a=b").await;
    turns += 1;
    assert_eq!((bench.turns(), bench.at()), (turns, Some("/a".to_owned())));

    // It is told of before the site is asked.
    let told = bench
        .passes
        .follow(&identity(), CallerScope::Admin, HOST, SiteTab::default())
        .unwrap();
    let seen = Arc::new(Mutex::new(None));
    let sees = Arc::clone(&seen);
    let opening = move || *sees.lock().unwrap() = Some(told.borrow().transitions);
    *bench.site.opening.lock().unwrap() = Some(Box::new(opening));
    bench.get("/b", HTML, "<p>").await;
    assert_eq!(*seen.lock().unwrap(), Some(turns + 1));

    // That its page began to arrive is told once it has, not before: a page
    // left before all of it is in is still one the frame was on.
    let told = bench
        .passes
        .follow(&identity(), CallerScope::Admin, HOST, SiteTab::default())
        .unwrap();
    assert!(told.borrow().arrived);
    let sees = Arc::clone(&seen);
    let before = told.clone();
    let opening = move || *sees.lock().unwrap() = Some(u64::from(before.borrow().arrived));
    *bench.site.opening.lock().unwrap() = Some(Box::new(opening));
    bench.get("/c", HTML, "<p>").await;
    assert_eq!(*seen.lock().unwrap(), Some(0));
    assert!(told.borrow().arrived);
}

impl Bench {
    // The web marks that the frame goes back or forward to `at`.
    fn marks(&self, at: &str) -> bool {
        let tab = SiteTab::default();
        self.passes
            .revisit(&identity(), CallerScope::Admin, HOST, tab, at)
    }
}

#[tokio::test]
async fn a_page_gone_back_to_is_shown_as_it_was_and_the_site_not_asked() {
    let bench = bench().await;
    let head = "200 OK\r\nContent-Type: text/html; charset=utf-8\r\nContent-Language: en\r\n\
                Set-Cookie: a=b";
    let page = r#"<link rel="icon" href="/i.png"><a href="b">b</a>"#;
    let first = bench.get("/a?q=1", head, page).await;
    assert!(first.body.contains(&format!("{}/b", bench.root())));
    bench.get("/b", HTML, "<p>").await;
    assert_eq!(bench.page().unwrap().icon, None);
    assert!(bench.marks("/a?q=1"));
    let turns = bench.turns();
    // What a page loads, or a frame within it, leaves the mark be.
    let css = "200 OK\r\nContent-Type: text/css";
    bench.get_as("/s", "sec-fetch-dest", "style", css).await;
    bench.get("/.weaver-frame/a?q=1", HTML, "<p>").await;
    let mut again = bench.own("/a?q=1").await;
    assert_eq!((again.status, &again.body), (first.status, &first.body));
    // Its length is known this time.
    let length = again.headers.remove(header::CONTENT_LENGTH).unwrap();
    assert_eq!(length, first.body.len().to_string());
    assert_eq!(again.headers, first.headers);
    assert_eq!(again.headers[header::CACHE_CONTROL], "no-store");
    assert!(!again.headers.contains_key(header::SET_COOKIE));
    let shown = bench.page().unwrap();
    assert_eq!(shown.at.as_deref(), Some("/a?q=1"));
    assert_eq!(shown.icon.as_deref(), Some("/i.png"));
    assert_eq!(shown.transitions, turns + 1);

    // Once alone, and only as the next page.
    let anew = bench.get("/a?q=1", HTML, "<p>new").await;
    assert_eq!(anew.body, "<p>new");
    assert!(bench.marks("/a?q=1"));
    bench.get("/c", HTML, "<p>").await;
    assert_eq!(bench.get("/a?q=1", HTML, "<p>3").await.body, "<p>3");
    assert!(bench.marks("/a?q=1"));
    let uri = format!("{SITES}{}/{HOST}/a?q=1", bench.pass);
    bench.answer(HTML, b"<p>posted");
    let posted = bench.send(Request::post(uri), "a=b").await;
    assert_eq!(posted.body, "<p>posted");
    // What is kept is what a GET was last given, never a form's answer.
    assert!(bench.marks("/a?q=1"));
    assert_eq!(bench.own("/a?q=1").await.body, "<p>3");

    // None of it is another session's or tab's.
    let second = SiteTab::new(1).unwrap();
    let other = CallerIdentity::Jwt([7; 32]);
    let give = |tab, who| bench.passes.give(HOST, tab, holder(who), SiteScripts::On);
    give(SiteTab::default(), other.clone()).unwrap();
    let beside = give(second, identity()).unwrap();
    for (who, tab) in [(&other, SiteTab::default()), (&identity(), second)] {
        let marked = bench
            .passes
            .revisit(who, CallerScope::Admin, HOST, tab, "/a?q=1");
        assert!(!marked);
    }
    assert!(bench.marks("/a?q=1"));
    bench.answer(HTML, b"<p>beside");
    let uri = format!("{SITES}{beside}/{HOST}/a?q=1");
    assert_eq!(bench.send(Request::get(uri), "").await.body, "<p>beside");
    assert_eq!(bench.own("/a?q=1").await.body, "<p>3");
}

#[tokio::test]
async fn a_kept_page_that_does_not_unpack_is_asked_of_the_site() {
    let bench = bench().await;
    bench.get("/on", HTML, "<p>").await;
    let whole = KeptPage::pack(HeaderMap::new(), PageIcon::default(), b"<p>kept").unwrap();
    let garbled = KeptPage {
        packed: Arc::new(b"none of it".to_vec()),
        ..whole.clone()
    };
    let longer = KeptPage {
        length: PACKED_INLINE_BYTES + 1,
        ..whole
    };
    for page in [garbled, longer] {
        bench.passes.keep(&bench.pass, HOST, "/a", page);
        assert!(bench.marks("/a"));
        // The site fails as well: nothing is left of what was kept.
        let failed = "500 Broken\r\nContent-Type: text/plain";
        assert_eq!(bench.get("/a", failed, "no").await.body, "no");
        assert_eq!(bench.at().as_deref(), Some("/on"));
        assert!(!bench.marks("/a"));
    }
}

#[tokio::test]
async fn only_a_whole_page_the_frame_was_given_is_kept() {
    let bench = bench().await;
    let missing = "404 Not Found\r\nContent-Type: text/html";
    let file = "200 OK\r\nContent-Type: image/png";
    for (path, head) in [("/missing", missing), ("/file", file)] {
        bench.get(path, head, "a").await;
        assert!(!bench.marks(path), "{path}");
    }
    bench.get("/.weaver-frame/n", HTML, "<p>").await;
    bench.get_as("/x", "sec-fetch-dest", "empty", HTML).await;
    let uri = format!("{SITES}{}/{HOST}/form", bench.pass);
    bench.answer(HTML, b"<p>");
    bench.send(Request::post(uri), "a=b").await;
    for path in ["/n", "/.weaver-frame/n", "/x", "/form"] {
        assert!(!bench.marks(path), "{path}");
    }

    let most = "a".repeat(MAX_KEPT_PAGE_BYTES);
    assert!(bench.get("/most", HTML, &most).await.body == most);
    assert!(bench.marks("/most"));
    assert!(bench.own("/most").await.body == most);
    let over = format!("{most}a");
    assert!(bench.get("/over", HTML, &over).await.body == over);
    assert!(!bench.marks("/over"));
    // It is given anew, and what it was before is not that.
    assert!(bench.get("/most", HTML, &over).await.body == over);
    assert!(!bench.marks("/most"));

    // One the browser leaves, and one the site breaks off.
    let left = bench.packed("/left", HTML, b"<p>").await;
    assert_eq!(left.status(), StatusCode::OK);
    drop(left);
    assert!(!bench.marks("/left"));
    let cut = b"HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: 9\r\n\r\n<p>";
    bench.site.answers.lock().unwrap().push_back(cut.to_vec());
    let request = Request::get(format!("{SITES}{}/{HOST}/cut", bench.pass))
        .header(header::HOST, WEAVER)
        .body(Body::empty());
    let broken = bench.app.clone().oneshot(request.unwrap()).await.unwrap();
    assert_eq!(broken.status(), StatusCode::OK);
    assert!(to_bytes(broken.into_body(), usize::MAX).await.is_err());
    assert!(!bench.marks("/cut"));
}

#[tokio::test]
async fn the_icon_of_a_page_is_the_first_of_its_own_site() {
    let bench = bench().await;
    let icon = async |body: &str| {
        bench.get("/dir/p?q", HTML, body).await;
        bench.page().unwrap().icon
    };
    assert_eq!(
        icon(
            r##"<link rel="stylesheet" href="s.css"><link rel="mask-icon" href="m.svg">
<link rel="icon" href="http://other.i2p/i.png"><link rel="icon" href="https://example.org/i.png">
<link rel="icon" href="data:image/png;base64,AA"><link rel="icon"><link rel="icon" href="#i">
<link rel="Shortcut ICON" href="i.png?a=1&amp;b=2#x"><link rel="icon" href="/late.png">"##
        )
        .await
        .as_deref(),
        Some("/dir/i.png?a=1&b=2")
    );
    assert_eq!(icon("<p>").await, None);
    let touch = r#"<link rel="apple-touch-icon" href="http://tracker.i2p/t.png">"#;
    assert_eq!(icon(touch).await.as_deref(), Some("/t.png"));
    // Those of a page within it, or that a script reads, are not its own.
    let other = format!("{SITES}{}/{HOST}", bench.pass);
    for (path, dest) in [("/.weaver-frame/n", "iframe"), ("/n", "empty")] {
        bench.answer(HTML, br#"<link rel="icon" href="/n.png">"#);
        let uri = format!("{other}{path}");
        let request = Request::get(uri).header("sec-fetch-dest", dest);
        bench.send(request, "").await;
        assert_eq!(bench.page().unwrap().icon.as_deref(), Some("/t.png"));
    }
}

// The web shows a page's icon in a page of its own, by this address.
#[tokio::test]
async fn an_icon_is_shown_as_an_image_and_leaves_the_frame_be() {
    let bench = bench().await;
    bench.get("/on", HTML, "<p>").await;
    let png = "200 OK\r\nContent-Type: image/png";
    let shown = bench.get_as("/i.png", "sec-fetch-dest", "image", png).await;
    assert_eq!(shown.status, StatusCode::OK);
    assert_eq!(shown.headers[header::CONTENT_TYPE], "image/png");
    assert_eq!(shown.headers[header::X_CONTENT_TYPE_OPTIONS], "nosniff");
    let policy = shown.headers[header::CONTENT_SECURITY_POLICY]
        .to_str()
        .unwrap();
    assert!(policy.starts_with("sandbox allow-scripts allow-forms allow-downloads; "));
    assert_eq!((bench.at().as_deref(), bench.turns()), (Some("/on"), 1));
}

const PNG: &[u8] = b"\x89PNG\r\n\x1a\n fixture";

impl Bench {
    // What the site answers with at `path` as `head` and `body`, sent whole.
    async fn image(&self, path: &str, head: &str, body: &[u8]) {
        let shown = self.packed(path, head, body).await;
        self.sent_as(shown, body).await;
    }

    async fn sent_as(&self, shown: Response, body: &[u8]) {
        let sent = to_bytes(shown.into_body(), usize::MAX).await.unwrap();
        assert!(sent == body);
        self.sites.0.icons.saved().await;
    }

    async fn icon(&self) -> Option<SiteIcon> {
        let store = BrowsingStore::new(self.db.datastore());
        store.site_icon(HOST).await.unwrap()
    }

    async fn icon_saved(&self) -> UnixSeconds {
        let store = BrowsingStore::new(self.db.datastore());
        store.site_icons_saved(&[HOST]).await.unwrap()[HOST]
    }

    // Of `/i2p/icon/`, to the browser that is signed in.
    async fn saved_icon(&self, host: &str) -> Response {
        self.asks_icon(host, Some(COOKIE)).await
    }

    async fn asks_icon(&self, host: &str, cookie: Option<&str>) -> Response {
        let mut request = Request::get(format!("/i2p/icon/{host}?v=1"))
            .header(header::HOST, WEAVER)
            .extension(ConnectInfo(
                "192.0.2.7:50000".parse::<SocketAddr>().unwrap(),
            ));
        if let Some(cookie) = cookie {
            request = request.header(header::COOKIE, cookie);
        }
        let request = request.body(Body::empty()).unwrap();
        self.app.clone().oneshot(request).await.unwrap()
    }
}

fn png(bytes: &[u8]) -> Option<SiteIcon> {
    Some(SiteIcon {
        kind: SiteIconKind::Png,
        bytes: bytes.to_vec(),
    })
}

#[tokio::test]
async fn the_icon_of_the_page_shown_is_saved_and_served() {
    let bench = bench().await;
    let head = "200 OK\r\nContent-Type: image/png";
    // No page is in that it could be the icon of.
    bench.image("/favicon.ico", head, PNG).await;
    assert_eq!(bench.icon().await, None);

    let page = r#"<link rel="icon" href="/i.png?a=1&amp;b=2">"#;
    bench.get("/", HTML, page).await;
    for other in ["/favicon.ico", "/i.png", "/.weaver-frame/i.png?a=1&b=2"] {
        bench.image(other, head, PNG).await;
        assert_eq!(bench.icon().await, None, "{other}");
    }
    // What is held is what it unpacks to, and what is sent is what came.
    let gzip = "200 OK\r\nContent-Type: image/png\r\nContent-Encoding: gzip";
    let shown = bench
        .packed("/i.png?a=1&b=2", gzip, &pack(Pack::Gzip, PNG))
        .await;
    assert_eq!(shown.headers()[header::CONTENT_TYPE], "image/png");
    assert_eq!(shown.headers()[header::CONTENT_ENCODING], "gzip");
    let length = pack(Pack::Gzip, PNG).len().to_string();
    assert_eq!(shown.headers()[header::CONTENT_LENGTH], length.as_str());
    bench.sent_as(shown, &pack(Pack::Gzip, PNG)).await;
    assert_eq!(bench.icon().await, png(PNG));

    let opened = bench.opened();
    let served = bench.saved_icon(HOST).await;
    assert_eq!(served.status(), StatusCode::OK);
    for (name, value) in [
        (header::CONTENT_TYPE, "image/png"),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        (
            header::CONTENT_SECURITY_POLICY,
            "default-src 'none'; sandbox",
        ),
        (header::CACHE_CONTROL, "private, max-age=86400"),
    ] {
        assert_eq!(served.headers()[&name], value, "{name}");
    }
    let served = to_bytes(served.into_body(), usize::MAX).await.unwrap();
    assert_eq!(served, PNG);
    assert_eq!(bench.opened(), opened);

    // A page that names none has the site's own, here of a length untold.
    bench.get("/plain", HTML, "<p>").await;
    let ico = b"HTTP/1.1 200 OK\r\nContent-Type: image/vnd.microsoft.icon\r\n\
        Connection: close\r\n\r\nico";
    bench.site.answers.lock().unwrap().push_back(ico.to_vec());
    let uri = format!("{SITES}{}/{HOST}/favicon.ico", bench.pass);
    let request = Request::get(uri).header(header::HOST, WEAVER);
    let request = request.body(Body::empty()).unwrap();
    let shown = bench.app.clone().oneshot(request).await.unwrap();
    bench.sent_as(shown, b"ico").await;
    let held = SiteIcon {
        kind: SiteIconKind::Ico,
        bytes: b"ico".to_vec(),
    };
    assert_eq!(bench.icon().await, Some(held));
    let served = bench.saved_icon(HOST).await;
    assert_eq!(served.headers()[header::CONTENT_TYPE], "image/x-icon");
}

#[tokio::test]
async fn what_is_no_small_image_is_passed_on_and_not_saved() {
    let bench = bench().await;
    bench.get("/", HTML, "<p>").await;
    let large = vec![7; MAX_SITE_ICON_BYTES + 1];
    let packed = pack(Pack::Gzip, &large);
    assert!(packed.len() < MAX_SITE_ICON_BYTES);
    for (head, body) in [
        ("200 OK\r\nContent-Type: image/png", &large[..]),
        (
            "200 OK\r\nContent-Type: image/png\r\nContent-Encoding: gzip",
            &packed,
        ),
        // It says it is packed, and is not.
        (
            "200 OK\r\nContent-Type: image/png\r\nContent-Encoding: gzip",
            PNG,
        ),
        (
            "200 OK\r\nContent-Type: image/png\r\nContent-Encoding: other",
            PNG,
        ),
        ("200 OK\r\nContent-Type: image/svg+xml", b"<svg/>"),
        ("200 OK\r\nContent-Type: text/plain", PNG),
        ("200 OK", PNG),
        ("200 OK\r\nContent-Type: image/png", b""),
        ("404 Not Found\r\nContent-Type: image/png", PNG),
        (
            "206 Partial Content\r\nContent-Type: image/png\r\nContent-Range: bytes 0-1/9",
            PNG,
        ),
    ] {
        bench.image("/favicon.ico", head, body).await;
        assert_eq!(bench.icon().await, None, "{head}");
    }
    // One that does not say how large it is.
    let head = b"HTTP/1.1 200 OK\r\nContent-Type: image/png\r\nConnection: close\r\n\r\n";
    let answer = [&head[..], &large].concat();
    bench.site.answers.lock().unwrap().push_back(answer);
    let uri = format!("{SITES}{}/{HOST}/favicon.ico", bench.pass);
    let request = Request::get(uri).header(header::HOST, WEAVER);
    let request = request.body(Body::empty()).unwrap();
    let shown = bench.app.clone().oneshot(request).await.unwrap();
    bench.sent_as(shown, &large).await;
    assert_eq!(bench.icon().await, None);
    // The largest there may be.
    let most = &large[1..];
    let head = "200 OK\r\nContent-Type: image/png";
    bench.image("/favicon.ico", head, most).await;
    assert_eq!(bench.icon().await, png(most));
}

#[tokio::test]
async fn an_icon_that_comes_again_is_written_once() {
    let bench = bench().await;
    bench.get("/", HTML, "<p>").await;
    let head = "200 OK\r\nContent-Type: image/png";
    bench.image("/favicon.ico", head, PNG).await;
    // Any write moves when it was saved on.
    let saved = bench.icon_saved().await;
    bench.image("/favicon.ico", head, PNG).await;
    assert_eq!(bench.icon_saved().await, saved);
    bench.image("/favicon.ico", head, b"another").await;
    assert!(bench.icon_saved().await > saved);
    assert_eq!(bench.icon().await, png(b"another"));
}

#[tokio::test]
async fn a_saved_icon_is_for_who_may_read_while_browsing_is_on() {
    let bench = bench().await;
    let icon = png(PNG).unwrap();
    let store = BrowsingStore::new(bench.db.datastore());
    store
        .save_site_icon(HOST, icon, UnixSeconds(1_800_000_000))
        .await
        .unwrap();
    assert_eq!(bench.saved_icon(HOST).await.status(), StatusCode::OK);
    for cookie in [None, Some("weaver_session=another")] {
        let refused = bench.asks_icon(HOST, cookie).await;
        assert_eq!(refused.status(), StatusCode::UNAUTHORIZED, "{cookie:?}");
    }
    for none in ["other.i2p", "Tracker.i2p", "tracker.example", "%2e%2e"] {
        let answer = bench.saved_icon(none).await;
        assert_eq!(answer.status(), StatusCode::NOT_FOUND, "{none}");
    }
    browse(&bench.db, false).await;
    let answer = bench.saved_icon(HOST).await;
    assert_eq!(answer.status(), StatusCode::NOT_FOUND);
    assert_eq!(bench.opened(), 0);
}

#[tokio::test]
async fn a_page_of_weavers_is_none_of_the_sites() {
    let bench = bench().await;
    let magnet = "magnet%3A%3Fxt%3Durn%3Abtih%3A0123456789abcdef0123456789abcdef01234567";
    let held = format!("/{ADD}?{magnet}");
    for own in [&held, &format!("/{LEAVE}/other.i2p/")] {
        bench.get("/on", HTML, "<p>").await;
        // In a frame within the page, it leaves the site's own where it was.
        let shown = bench.own(&format!("/.weaver-frame{own}")).await;
        assert_eq!(shown.status, StatusCode::OK, "{own}");
        assert_eq!(bench.at().as_deref(), Some("/on"), "{own}");
        let shown = bench.own(own).await;
        assert_eq!(shown.status, StatusCode::OK, "{own}");
        assert_eq!(bench.at(), None, "{own}");
        // The web takes the frame back, and nothing else does.
        assert!(!shown.body.contains("history"), "{}", shown.body);
    }
}

#[tokio::test]
async fn a_frame_within_a_page_stays_within_it() {
    let bench = bench().await;
    let page = r##"<iframe src="in?a"></iframe><frame src="/f"><embed src="e"><iframe src="#h"></iframe>
<iframe src="http://other.i2p/"></iframe><a href="next">n</a><img src="i.png">
<form action="go"></form><a href="http://other.i2p/x">o</a><meta http-equiv=refresh content="5; url=r">"##;
    let root = bench.root();
    for (path, mark) in [("/dir/", ""), ("/.weaver-frame/dir/", "/.weaver-frame")] {
        let shown = bench.get(path, HTML, page).await;
        for held in [
            format!(r#"<iframe src="{root}/.weaver-frame/dir/in?a""#),
            format!(r#"<frame src="{root}/.weaver-frame/f""#),
            format!(r#"<embed src="{root}/.weaver-frame/dir/e""#),
            r##"<iframe src="#h""##.to_owned(),
            format!(r#"<iframe src="{}""#, address::BLOCKED),
            format!(r#"href="{root}{mark}/dir/next""#),
            format!(r#"<img src="{root}/dir/i.png""#),
            format!(r#"action="{root}{mark}/dir/go""#),
            format!(r#"href="{root}/.weaver-leave/other.i2p/x""#),
            format!(r#"content="5; url={root}{mark}/dir/r""#),
        ] {
            assert!(shown.body.contains(&held), "{path} {held}\n{}", shown.body);
        }
        let away = bench.get(path, "302 Found\r\nLocation: /to", "").await;
        let to = format!("{root}{mark}/to");
        assert_eq!(away.headers[header::LOCATION], to, "{path}");
    }
    // The site is asked for its own addresses, with no mark.
    let asked = bench.site.asked.lock().unwrap();
    assert!(asked.iter().all(|asked| asked.starts_with("GET /dir/ ")));
    assert_eq!(asked.len(), 4);
    for (given, own) in [
        ("/", ("/", Place::Site)),
        ("/.weaver-frames/a", ("/.weaver-frames/a", Place::Site)),
        ("/a/.weaver-frame/b", ("/a/.weaver-frame/b", Place::Site)),
        ("/.weaver-frame", ("/", Place::Within)),
        ("/.weaver-frame/", ("/", Place::Within)),
        ("/.weaver-frame/a/", ("/a/", Place::Within)),
        ("/.weaver-frame/.weaver-frame/a", ("/a", Place::Within)),
    ] {
        assert_eq!(address::unmarked(given), own, "{given}");
    }
}

#[tokio::test]
async fn a_pass_to_one_site_shows_no_other() {
    let bench = bench().await;
    let other = bench
        .passes
        .give(
            "other.i2p",
            SiteTab::default(),
            holder(identity()),
            SiteScripts::On,
        )
        .unwrap();
    let pass = &bench.pass;
    bench.refused(format!("{SITES}{pass}/other.i2p/a")).await;
    bench.refused(format!("{SITES}{other}/{HOST}/a")).await;
    // Each is a live one to its own.
    assert!(bench.passes.holder(pass, HOST).is_some());
    assert!(bench.passes.holder(&other, "other.i2p").is_some());
}

#[tokio::test]
async fn a_redirect_off_the_site_is_not_followed_in_its_frame() {
    let bench = bench().await;
    let left = format!("/{LEAVE}/other.i2p/a?b");
    for status in [
        "301 Moved",
        "302 Found",
        "303 Other",
        "307 Again",
        "308 Moved",
    ] {
        for (to, held) in [
            ("http://other.i2p/a?b", format!("{}{left}", bench.root())),
            ("//other.i2p/a?b", format!("{}{left}", bench.root())),
            ("https://other.i2p/", address::BLOCKED.to_owned()),
            ("http://example.com/", address::BLOCKED.to_owned()),
            ("https://example.com/", address::BLOCKED.to_owned()),
            ("//example.com/", address::BLOCKED.to_owned()),
            ("http://192.0.2.1/", address::BLOCKED.to_owned()),
            ("ftp://example.com/", address::BLOCKED.to_owned()),
        ] {
            let head = format!("{status}\r\nLocation: {to}");
            let shown = bench.get("/", &head, "").await;
            assert!(status.starts_with(shown.status.as_str()), "{status}");
            assert_eq!(shown.headers[header::LOCATION], held, "{status} {to}");
        }
    }
    // Weaver's own page is what the frame is taken to, and it asks the web.
    let shown = bench.own(&left).await;
    assert_eq!(shown.status, StatusCode::OK);
    let told =
        r#"window.parent.postMessage({"kind":"leave","host":"other.i2p","path":"/a?b"}, "*")"#;
    assert!(shown.body.contains(told), "{}", shown.body);
    // Weaver asked the site it shows and no other.
    let opened = bench.site.opened.lock().unwrap();
    assert!(opened.iter().all(|(host, _)| host == HOST), "{opened:?}");
}

#[tokio::test]
async fn only_a_live_pass_to_the_site_lets_a_frame_in() {
    let bench = bench().await;
    let pass = bench.pass.clone();
    let shown = bench.get("/", "200 OK", "in").await;
    assert_eq!((shown.status, shown.body.as_str()), (StatusCode::OK, "in"));
    bench.site.opened.lock().unwrap().clear();

    bench.refused(format!("{SITES}wrong/{HOST}/")).await;
    bench.refused(format!("{SITES}{pass}/other.i2p/")).await;
    bench.refused(format!("{SITES}{pass}/example.com/")).await;
    bench.refused(format!("{SITES}{pass}/TRACKER.i2p/")).await;
    // The session it was given to ends, and it with that.
    let token = COOKIE.split_once('=').unwrap().1;
    bench
        .db
        .revoke_browser_session(&token_hash(token), Timestamp::now().as_second())
        .unwrap();
    bench.refused(format!("{SITES}{pass}/{HOST}/")).await;
    assert!(bench.passes.holder(&pass, HOST).is_none());
}

#[tokio::test]
async fn wrong_passes_are_limited() {
    let mut allowed = Vec::new();
    // One that a set of the site's scripts ended is as wrong as any.
    for ended in [false, true] {
        let mut bench = bench().await;
        let wrong = if ended {
            let old = bench.pass.clone();
            bench.passes.end_site(HOST);
            let next = bench.passes.give(
                HOST,
                SiteTab::default(),
                holder(identity()),
                SiteScripts::Off,
            );
            bench.pass = next.unwrap();
            old
        } else {
            "wrong".to_owned()
        };
        let wrong = format!("{SITES}{wrong}/{HOST}/");
        let mut refusals = 0;
        // The bound is the logins'.
        while bench.send(Request::get(&wrong), "").await.status == StatusCode::NOT_FOUND {
            refusals += 1;
        }
        allowed.push(refusals);
        let right = format!("{SITES}{}/{HOST}/", bench.pass);
        let shown = bench.send(Request::get(right), "").await;
        assert_eq!(shown.status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(bench.opened(), 0);
    }
    assert!(allowed[0] > 0);
    assert_eq!(allowed[0], allowed[1]);
}

#[tokio::test]
async fn no_site_is_shown_while_browsing_is_off() {
    let bench = bench().await;
    browse(&bench.db, false).await;
    bench
        .refused(format!("{SITES}{}/{HOST}/", bench.pass))
        .await;
}

#[tokio::test]
async fn a_site_page_may_ask_its_own_addresses_and_no_other() {
    let app = Router::new().layer(cors_layer(&RuntimeSecurityConfig::default(), "/base").unwrap());
    for (path, allowed) in [
        ("/base/i2p/site/pass/tracker.i2p/api", true),
        ("/base/graphql", false),
        ("/base/i2p/proxy.pac", false),
        ("/i2p/site/pass/tracker.i2p/api", false),
    ] {
        let request = Request::options(path)
            .header(header::ORIGIN, "null")
            .header(header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
            .body(Body::empty())
            .unwrap();
        let headers = app
            .clone()
            .oneshot(request)
            .await
            .unwrap()
            .headers()
            .clone();
        let given = headers.get(header::ACCESS_CONTROL_ALLOW_ORIGIN);
        assert_eq!(given.is_some(), allowed, "{path}");
        assert!(
            !headers.contains_key(header::ACCESS_CONTROL_ALLOW_CREDENTIALS),
            "{path}"
        );
    }
}

#[test]
fn a_jar_is_bounded_and_keeps_each_cookie_to_its_host_path_and_time() {
    use super::cookies::{MAX_COOKIE_BYTES, MAX_COOKIES, MAX_SITES};
    let now = Timestamp::now();
    let jar = Jar::default();
    let keep = |jar: &Jar, host: &str, path: &str, set: &str| {
        jar.keep(
            host,
            path,
            [&HeaderValue::from_str(set).unwrap()].into_iter(),
            now,
        );
    };
    let of = |jar: &Jar, host: &str, path: &str, now| {
        jar.of(host, path, now)
            .map(|value| value.to_str().unwrap().to_owned())
    };
    keep(&jar, "a.i2p", "/x/y", "one=1; Domain=i2p");
    keep(&jar, "a.i2p", "/", "two=2; Max-Age=60");
    keep(
        &jar,
        "a.i2p",
        "/",
        "old=1; Expires=Wed, 21-Oct-2015 07:28:00 GMT",
    );
    assert_eq!(
        of(&jar, "a.i2p", "/x/z", now).as_deref(),
        Some("one=1; two=2")
    );
    assert_eq!(of(&jar, "a.i2p", "/xy", now).as_deref(), Some("two=2"));
    assert_eq!(of(&jar, "b.i2p", "/x/z", now), None);
    let later = now + jiff::SignedDuration::from_secs(61);
    assert_eq!(of(&jar, "a.i2p", "/x/z", later).as_deref(), Some("one=1"));

    let long = format!("long={}", "x".repeat(MAX_COOKIE_BYTES));
    keep(&jar, "c.i2p", "/", &long);
    assert_eq!(of(&jar, "c.i2p", "/", now), None);
    for at in 0..=MAX_COOKIES {
        keep(&jar, "c.i2p", "/", &format!("n{at}=1"));
    }
    let held = of(&jar, "c.i2p", "/", now).unwrap();
    assert_eq!(held.split("; ").count(), MAX_COOKIES);
    assert!(!held.contains("n0="), "{held}");

    let jar = Jar::default();
    for at in 0..MAX_SITES {
        keep(&jar, &format!("h{at}.i2p"), "/", "n=1");
    }
    assert!(of(&jar, "h0.i2p", "/", now).is_some());
    keep(&jar, "new.i2p", "/", "n=1");
    assert!(of(&jar, "h0.i2p", "/", now).is_some());
    assert!(of(&jar, "h1.i2p", "/", now).is_none());
}

#[derive(Clone, Copy, Debug)]
enum Pack {
    Gzip,
    Zlib,
    Deflate,
    Brotli,
    Zstd,
}

const PACKS: [(Pack, &str); 5] = [
    (Pack::Gzip, "gzip"),
    (Pack::Zlib, "deflate"),
    (Pack::Deflate, "Deflate"),
    (Pack::Brotli, "br"),
    (Pack::Zstd, "zstd"),
];

fn pack(pack: Pack, plain: &[u8]) -> Vec<u8> {
    use std::io::Write;

    use flate2::Compression;
    use flate2::write::{DeflateEncoder, GzEncoder, ZlibEncoder};
    match pack {
        Pack::Gzip => {
            let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
            encoder.write_all(plain).unwrap();
            encoder.finish().unwrap()
        }
        Pack::Zlib => {
            let mut encoder = ZlibEncoder::new(Vec::new(), Compression::default());
            encoder.write_all(plain).unwrap();
            encoder.finish().unwrap()
        }
        Pack::Deflate => {
            let mut encoder = DeflateEncoder::new(Vec::new(), Compression::default());
            encoder.write_all(plain).unwrap();
            encoder.finish().unwrap()
        }
        Pack::Brotli => {
            let mut packed = Vec::new();
            let mut encoder = brotli::CompressorWriter::new(&mut packed, 4096, 5, 22);
            encoder.write_all(plain).unwrap();
            drop(encoder);
            packed
        }
        Pack::Zstd => zstd::encode_all(plain, 3).unwrap(),
    }
}

#[test]
fn a_site_is_asked_for_the_codings_its_browser_takes() {
    let asked = |accepts: Option<&'static str>, range: bool| {
        let mut browser = HeaderMap::new();
        if let Some(accepts) = accepts {
            browser.insert(header::ACCEPT_ENCODING, HeaderValue::from_static(accepts));
        }
        if range {
            browser.insert(header::RANGE, HeaderValue::from_static("bytes=0-1"));
        }
        coding::asked(&browser).to_str().unwrap().to_owned()
    };
    let all = "gzip, deflate, br, zstd";
    assert_eq!(asked(Some(all), false), all);
    assert_eq!(asked(Some("*"), false), all);
    assert_eq!(asked(Some("gzip, deflate"), false), "gzip, deflate");
    assert_eq!(asked(Some("br;q=0, zstd;q=0.1, x"), false), "zstd");
    assert_eq!(asked(None, false), "identity");
    assert_eq!(asked(Some(all), true), "identity");
}

#[test]
fn an_answers_coding_is_one_that_is_known_or_other() {
    let of = |values: &[&'static str]| {
        let mut headers = HeaderMap::new();
        for value in values {
            headers.append(header::CONTENT_ENCODING, HeaderValue::from_static(value));
        }
        Coding::of(&headers)
    };
    for (values, coding) in [
        (&[][..], Coding::Identity),
        (&["identity"], Coding::Identity),
        (&[" GZIP "], Coding::Gzip),
        (&["x-gzip"], Coding::Gzip),
        (&["deflate"], Coding::Deflate),
        (&["identity, br"], Coding::Brotli),
        (&["zstd"], Coding::Zstd),
        (&["compress"], Coding::Other),
        (&["gzip, br"], Coding::Other),
        (&["gzip", "gzip"], Coding::Other),
    ] {
        assert_eq!(of(values), coding, "{values:?}");
    }
}

#[tokio::test]
async fn a_packed_page_is_unpacked_as_it_comes_and_rewritten() {
    let bench = bench().await;
    // Longer than any decoder's window of a step, and of lines that differ.
    let mut lines = String::new();
    let mut n = 1u32;
    while lines.len() < 3 * 1024 * 1024 {
        n = n.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        lines += &format!("<tr><td>{n:x}</td><td>some words of a row</td></tr>\n");
    }
    let page = |link: &str| format!("<a href=\"{link}\">t</a>{lines}<a href=\"{link}\">u</a>");
    let (sent, shown) = (page("/t"), page(&format!("{}/t", bench.root())));
    for (packing, name) in PACKS {
        let packed = pack(packing, sent.as_bytes());
        println!("{packing:?}: {} bytes of {}", packed.len(), sent.len());
        let head = format!("200 OK\r\nContent-Type: text/html\r\nContent-Encoding: {name}");
        let answer = bench.packed("/", &head, &packed).await;
        assert_eq!(answer.status(), StatusCode::OK, "{packing:?}");
        let headers = answer.headers();
        assert!(!headers.contains_key(header::CONTENT_ENCODING));
        assert!(!headers.contains_key(header::CONTENT_LENGTH));
        let body = to_bytes(answer.into_body(), usize::MAX).await.unwrap();
        assert!(body == shown.as_bytes(), "{packing:?}");

        let head = format!("200 OK\r\nContent-Type: text/css\r\nContent-Encoding: {name}");
        let sheet = pack(packing, b"a{b:url(/c.png)}");
        let answer = bench.packed("/", &head, &sheet).await;
        let body = to_bytes(answer.into_body(), usize::MAX).await.unwrap();
        let sheet = format!("a{{b:url(\"{}/c.png\")}}", bench.root());
        assert_eq!(body, sheet.as_bytes(), "{packing:?}");
    }
    let asked = bench.site.asked.lock().unwrap()[0].to_ascii_lowercase();
    let all = "\r\naccept-encoding: gzip, deflate, br, zstd\r\n";
    assert!(asked.contains(all), "{asked}");
}

#[tokio::test]
async fn a_packed_page_cut_short_breaks_off() {
    let bench = bench().await;
    let page = "<p>some words</p>\n".repeat(20) + "<p>the last</p>";
    for (packing, name) in PACKS {
        let packed = pack(packing, page.as_bytes());
        let whole = packed.len();
        let head = format!("200 OK\r\nContent-Type: text/html\r\nContent-Encoding: {name}");
        for length in [1, whole / 2, whole - 1, whole] {
            let answer = bench.packed("/", &head, &packed[..length]).await;
            assert_eq!(answer.status(), StatusCode::OK);
            let read = to_bytes(answer.into_body(), usize::MAX).await;
            assert_eq!(read.is_ok(), length == whole, "{packing:?} {length}");
        }
        // One of no bytes has none missing.
        let answer = bench.packed("/", &head, b"").await;
        let read = to_bytes(answer.into_body(), usize::MAX).await.unwrap();
        assert!(read.is_empty(), "{packing:?}");
    }
}

#[tokio::test]
async fn a_packed_page_past_its_bounds_breaks_off() {
    let bench = bench().await;
    for (packing, name) in PACKS {
        // Few bytes that make very many.
        let small = pack(packing, &vec![b' '; 4 * MAX_STEP_UNPACKED_BYTES]);
        assert!(small.len() < 16 * 1024, "{packing:?} {}", small.len());
        let head = format!("200 OK\r\nContent-Type: text/html\r\nContent-Encoding: {name}");
        let answer = bench.packed("/", &head, &small).await;
        let read = to_bytes(answer.into_body(), usize::MAX).await;
        assert!(read.is_err(), "{packing:?}");

        // However small the parts are that they come in.
        let coding = Coding::of(&HeaderMap::from_iter([(
            header::CONTENT_ENCODING,
            HeaderValue::from_static(name),
        )]));
        let parts: Vec<_> = small
            .chunks(1)
            .map(|byte| Ok::<_, Unreadable>(Bytes::copy_from_slice(byte)))
            .collect();
        let parts = Body::from_stream(stream::iter(parts));
        let read = coding::unpacked(parts, coding, MAX_UNPACKED_BYTES);
        assert!(to_bytes(read, usize::MAX).await.is_err(), "{packing:?}");

        // And one past the whole bound, though each step is within its own.
        let plain: Vec<u8> = (0..200_000u32).flat_map(u32::to_le_bytes).collect();
        let packed = pack(packing, &plain);
        for (most, whole) in [(plain.len(), true), (plain.len() - 1, false)] {
            let body = coding::unpacked(Body::from(packed.clone()), coding, most);
            let read = to_bytes(body, usize::MAX).await;
            assert_eq!(read.is_ok_and(|read| read == plain), whole, "{packing:?}");
        }
    }
}

#[tokio::test]
async fn what_is_passed_on_keeps_its_coding() {
    let bench = bench().await;
    let image: Vec<u8> = (0..=255).cycle().take(5000).collect();
    let coded = PACKS.map(|(packing, name)| (pack(packing, &image), name));
    let unknown = [(image.clone(), "compress"), (image, "gzip, br")];
    for (packed, name) in coded.into_iter().chain(unknown) {
        let head =
            format!("200 OK\r\nContent-Type: image/png\r\nETag: \"a\"\r\nContent-Encoding: {name}");
        let answer = bench.packed("/a.png", &head, &packed).await;
        assert_eq!(answer.status(), StatusCode::OK, "{name}");
        let headers = answer.headers().clone();
        assert_eq!(headers[header::CONTENT_ENCODING], name);
        assert_eq!(headers[header::CONTENT_LENGTH], packed.len().to_string());
        assert_eq!(headers[header::ETAG], "\"a\"");
        let body = to_bytes(answer.into_body(), usize::MAX).await.unwrap();
        assert!(body == packed, "{name}");
        // At a name that is looked into, too.
        let answer = bench.packed("/a.torrent", &head, &packed).await;
        assert_eq!(answer.headers()[header::CONTENT_ENCODING], name);
        let body = to_bytes(answer.into_body(), usize::MAX).await.unwrap();
        assert!(body == packed, "{name}");
    }
    for name in ["compress", "gzip, br"] {
        for kind in ["text/html", "text/css", "application/x-bittorrent"] {
            let head = format!("200 OK\r\nContent-Type: {kind}\r\nContent-Encoding: {name}");
            let answer = bench.packed("/", &head, b"x").await;
            assert_eq!(answer.status(), StatusCode::BAD_GATEWAY, "{kind} {name}");
            assert!(!answer.headers().contains_key(header::CONTENT_ENCODING));
        }
    }
}

#[tokio::test]
async fn a_packed_torrent_file_is_held_unpacked() {
    let bench = bench().await;
    let torrent = [
        &b"d4:infod6:lengthi5e4:name1:a12:piece lengthi16384e6:pieces20:"[..],
        &[b'x'; 20],
        b"ee",
    ]
    .concat();
    for (packing, name) in PACKS {
        for (path, kind) in [
            ("/get", "application/x-bittorrent"),
            ("/a.torrent", "application/octet-stream"),
        ] {
            let head = format!("200 OK\r\nContent-Type: {kind}\r\nContent-Encoding: {name}");
            let answer = bench.packed(path, &head, &pack(packing, &torrent)).await;
            assert_eq!(answer.status(), StatusCode::OK, "{packing:?} {path}");
            let body = to_bytes(answer.into_body(), usize::MAX).await.unwrap();
            let body = std::str::from_utf8(&body).unwrap();
            assert!(body.contains(r#"{"kind":"held"}"#), "{packing:?} {path}");
        }
    }
}

#[tokio::test]
async fn a_site_with_its_scripts_off_runs_none_and_weavers_own_pages_still_do() {
    let mut bench = bench().await;
    let held_by = |shown: &Shown| {
        let mut given = shown
            .headers
            .get_all(header::CONTENT_SECURITY_POLICY)
            .iter();
        let policy = given.next().unwrap().to_str().unwrap().to_owned();
        assert!(given.next().is_none());
        policy
    };
    let html = "200 OK\r\nContent-Type: text/html";
    let torrent = "d4:infod6:lengthi5e4:name1:a12:piece lengthi16384e6:pieces20:\
                   xxxxxxxxxxxxxxxxxxxxee";
    // The pass of before ends with the set, and the next one follows it.
    for scripts in [SiteScripts::Off, SiteScripts::On] {
        bench.set_scripts(scripts).await;
        let site = format!("http://{WEAVER}{}/", bench.root());
        let of_site = match scripts {
            SiteScripts::Off => policy_off(&site),
            SiteScripts::On => policy_on(&site),
        };
        // Whatever the site answers with is the site's: a page, one that is
        // what Weaver writes itself, a file, an answer Weaver makes of a bad
        // one, and a redirect to a page of Weaver's.
        let link = r#"<a href="http://other.i2p/x">o</a><a href="magnet:?xt=urn:btih:00">m</a>"#;
        let page = bench.get("/", html, link).await;
        assert_eq!(held_by(&page), of_site);
        let root = bench.root();
        for held in [
            format!(r#"href="{root}/{LEAVE}/other.i2p/x""#),
            format!(r#"href="{root}/{ADD}?magnet"#),
        ] {
            assert!(page.body.contains(&held), "{held}\n{}", page.body);
        }
        let ours = r#"<script>window.parent.postMessage({"kind":"held"}, "*")</script>"#;
        let away = format!("302 Found\r\nLocation: /{LEAVE}/other.i2p/");
        for (path, head, body, status) in [
            ("/", html, ours, StatusCode::OK),
            (
                "/a.svg",
                "200 OK\r\nContent-Type: image/svg+xml",
                "<svg/>",
                StatusCode::OK,
            ),
            ("/", away.as_str(), "", StatusCode::FOUND),
        ] {
            let shown = bench.get(path, head, body).await;
            assert_eq!(shown.status, status, "{head}");
            assert_eq!(held_by(&shown), of_site, "{head}");
        }

        // So is what says that nothing came of what a page loads.
        bench.answer(TORRENT, b"d8:not one");
        let uri = format!("{SITES}{}/{HOST}/a.torrent", bench.pass);
        let loads = Request::get(uri).header("sec-fetch-dest", "empty");
        let shown = bench.send(loads, "").await;
        assert_eq!(shown.status, StatusCode::BAD_GATEWAY);
        assert_eq!(held_by(&shown), of_site);

        // Weaver's own tell the web by script, whichever way.
        let left = bench.own(&format!("/{LEAVE}/other.i2p/x")).await;
        assert!(
            left.body
                .contains(r#"postMessage({"kind":"leave","host":"other.i2p""#)
        );
        assert_eq!(held_by(&left), policy_on(&site));
        let link = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567";
        let given = Address::new("/base", &bench.pass, HOST, "/", Place::Site).unwrap();
        let given = given.map(link, Use::Go).unwrap();
        let magnet = bench.own(given.strip_prefix(&root).unwrap()).await;
        let file = bench.get("/a.torrent", TORRENT, torrent).await;
        for held in [&magnet, &file] {
            assert_eq!(held.status, StatusCode::OK, "{}", held.body);
            assert!(held.body.contains(r#"postMessage({"kind":"held"}"#));
            assert_eq!(held_by(held), policy_on(&site));
        }
    }
}

const TORRENT: &str = "200 OK\r\nContent-Type: application/x-bittorrent";

#[tokio::test]
async fn what_a_page_shows_without_scripts_is_rewritten_as_the_page_is() {
    let mut bench = bench().await;
    let html = "200 OK\r\nContent-Type: text/html";
    let page = |within: &str| format!("<p>a</p><noscript>{within}</noscript><a href=\"/b\">b</a>");
    let shown = |root: &str, within: &str| {
        format!("<p>a</p><noscript>{within}</noscript><a href=\"{root}/b\">b</a>")
    };
    // With scripts on it is text, which nothing loads or links by.
    let hint = r#"<link rel=preconnect href="//example.com">"#;
    assert_eq!(
        bench.get("/", html, &page(hint)).await.body,
        shown(&bench.root(), hint)
    );

    bench.set_scripts(SiteScripts::Off).await;
    let root = bench.root();
    for (within, held) in [
        ("", String::new()),
        ("caf\u{e9} &amp; a < b", "caf\u{e9} &amp; a < b".to_owned()),
        (hint, String::new()),
        (r#"<base href="//example.com">"#, String::new()),
        (
            r#"<a href="/c">c</a>"#,
            format!(r#"<a href="{root}/c">c</a>"#),
        ),
        (
            r#"<a href="http://other.i2p/c">c</a>"#,
            format!(r#"<a href="{root}/{LEAVE}/other.i2p/c">c</a>"#),
        ),
        (
            "<meta http-equiv=refresh content=\"0; url=/c\">",
            format!("<meta http-equiv=refresh content=\"0; url={root}/c\">"),
        ),
        (
            "<style>b{c:url(/d.png)}</style>",
            format!("<style>b{{c:url(\"{root}/d.png\")}}</style>"),
        ),
    ] {
        let given = bench.get("/", html, &page(within)).await.body;
        assert_eq!(given, shown(&root, &held), "{within}");
    }
    // What would have a browser read on past its end is left out.
    for open in [
        "<p title=\"",
        "<p title='x' ",
        "<!-- ",
        "<!",
        "</",
        "<style>",
        "<textarea>",
        "<noscript>x",
        "<plaintext>",
        "<svg>",
        "<svg><desc>",
        "<weaver-end><!--",
    ] {
        let given = bench.get("/", html, &page(open)).await.body;
        assert_eq!(given, shown(&root, ""), "{open}");
    }
}

impl Bench {
    // What a frame is given at `path` once the site is `wrong`, as a browser
    // asks for it to show in `dest`.
    async fn fails(&self, wrong: impl FnOnce(&Site), path: &str, dest: &str) -> Shown {
        wrong(&self.site);
        let uri = format!("{SITES}{}/{HOST}{path}", self.pass);
        let request = Request::get(uri).header("sec-fetch-dest", dest);
        self.send(request, "").await
    }
}

fn no_route(site: &Site) {
    *site.refuses.lock().unwrap() = Some(Unopened::NoRoute);
}

fn answers(site: &Site, answer: Vec<u8>) {
    site.answers.lock().unwrap().push_back(answer);
}

fn garbled(site: &Site) {
    answers(site, b"no answer of any kind\r\n\r\n".to_vec());
}

fn no_torrent(site: &Site) {
    let body = "d8:not one";
    let length = body.len();
    let answer = format!("HTTP/1.1 {TORRENT}\r\nContent-Length: {length}\r\n\r\n{body}");
    answers(site, answer.into_bytes());
}

fn vast_torrent(site: &Site) {
    let length = MAX_TORRENT_FILE_BYTES + 1;
    let head = format!("HTTP/1.1 {TORRENT}\r\nContent-Length: {length}\r\n\r\n");
    let body = format!("d{}", "8".repeat(length - 1));
    answers(site, [head, body].concat().into_bytes());
}

#[tokio::test]
async fn a_page_that_fails_tells_the_web_why() {
    let mut bench = bench().await;
    type Cause = (fn(&Site), &'static str, StatusCode, &'static str);
    let causes: [Cause; 4] = [
        (no_route, "/a", Refusal::RouteDown.status(), "route_down"),
        (garbled, "/b", Refusal::BadAnswer.status(), "bad_answer"),
        (
            no_torrent,
            "/c.torrent",
            StatusCode::BAD_GATEWAY,
            "not_a_torrent",
        ),
        (
            vast_torrent,
            "/d.torrent",
            StatusCode::BAD_GATEWAY,
            "torrent_too_large",
        ),
    ];
    for scripts in [SiteScripts::On, SiteScripts::Off] {
        bench.set_scripts(scripts).await;
        let site = format!("http://{WEAVER}{}/", bench.root());
        for (wrong, path, status, reason) in causes {
            let told = format!(r#"postMessage({{"kind":"failed","reason":"{reason}"}}, "*")"#);
            let shown = bench.fails(wrong, path, "iframe").await;
            assert_eq!(shown.status, status, "{reason}");
            assert!(shown.body.contains(&told), "{reason}\n{}", shown.body);
            assert_eq!(shown.headers[header::CACHE_CONTROL], "no-store", "{reason}");
            // It tells by script, whether or not the site's own are on.
            assert_eq!(
                shown.headers[header::CONTENT_SECURITY_POLICY],
                policy_on(&site),
                "{reason}"
            );
            // The address stays, to be tried again.
            assert_eq!(bench.at().as_deref(), Some(path), "{reason}");

            // Neither what a page loads nor a frame within it is the tab's.
            let within = format!("/.weaver-frame{path}");
            for (path, dest) in [(path, "image"), (within.as_str(), "iframe")] {
                let shown = bench.fails(wrong, path, dest).await;
                assert_eq!(shown.status, status, "{reason} {dest}");
                assert!(!shown.body.contains("<script"), "{reason} {dest}");
                assert_eq!(shown.headers[header::CACHE_CONTROL], "no-store");
            }
        }
    }
}

#[tokio::test]
async fn a_page_the_site_never_answers_for_tells_that_it_took_too_long() {
    for (path, dest, tells) in [
        ("/a", "iframe", true),
        ("/a", "image", false),
        ("/.weaver-frame/a", "iframe", false),
    ] {
        let bench = bench().await;
        let silent = |site: &Site| {
            *site.silent.lock().unwrap() = true;
            // The clock then runs on once nothing else is left to do.
            *site.opening.lock().unwrap() = Some(Box::new(tokio::time::pause));
        };
        let shown = bench.fails(silent, path, dest).await;
        tokio::time::resume();
        assert_eq!(shown.status, StatusCode::GATEWAY_TIMEOUT, "{path} {dest}");
        let told = r#"postMessage({"kind":"failed","reason":"timed_out"}, "*")"#;
        assert_eq!(shown.body.contains(told), tells, "{path} {dest}");
    }
}

#[path = "look_tests.rs"]
mod looks;
