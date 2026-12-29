// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::VecDeque;
use std::sync::Mutex;

use async_trait::async_trait;
use axum::body::to_bytes;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tower::ServiceExt;
use weaver_server_api::auth::CallerIdentity;
use weaver_server_api::auth::types::NetworkRequestSecurityContext;
use weaver_server_core::Database;
use weaver_server_core::auth::repository::AuthRepositoryQueries;
use weaver_server_core::auth::{
    ApiKeyCache, BrowserSession, LoginAuthCache, SignInMethod, hash_api_key,
};
use weaver_server_core::persistence::i2p::{BrowsingBind, BrowsingSettings, BrowsingStore};
use weaver_server_core::proxies::browsing_proxy::{Sites, Slots, TunnelStream, Unopened};
use weaver_server_core::security::{CallerScope, RuntimeSecurityConfig};

use super::*;
use crate::http::SessionToken;
use crate::http::cors_layer;

const HOST: &str = "tracker.i2p";
const COOKIE: &str = "weaver_session=fixture-i2p-site";
const WEAVER: &str = "weaver.lan:9090";

// A site inside the process: gives each stream the next answer, and records
// what was asked of it and of whom.
#[derive(Default)]
struct Site {
    answers: Mutex<VecDeque<String>>,
    opened: Mutex<Vec<(String, u16)>>,
    asked: Arc<Mutex<Vec<String>>>,
}

#[async_trait]
impl Sites for Site {
    async fn open(&self, host: &str, port: u16) -> Result<Box<dyn TunnelStream>, Unopened> {
        self.opened.lock().unwrap().push((host.to_owned(), port));
        let answer = self.answers.lock().unwrap().pop_front().unwrap();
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
            // Cut small, as nothing says where a chunk ends.
            for part in answer.as_bytes().chunks(7) {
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

struct Bench {
    db: Database,
    passes: I2pSitePasses,
    site: Arc<Site>,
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

async fn bench() -> Bench {
    let db = Database::open_in_memory().unwrap();
    browse(&db, true).await;
    let now = Utc::now().timestamp();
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
    let passes = I2pSitePasses::default();
    let pass = passes
        .give(HOST, holder(CallerIdentity::Jwt(hash_api_key(token))))
        .unwrap();
    let site = Arc::new(Site::default());
    let reach = Reach::new(site.clone(), Slots::default());
    let app = routes(I2pSites::new(move || Some(reach.clone())))
        .layer(Extension(auth))
        .layer(Extension(passes.clone()))
        .layer(Extension(BaseUrl(Arc::new("/base".to_owned()))));
    Bench {
        db,
        passes,
        site,
        app,
        pass,
    }
}

struct Shown {
    status: StatusCode,
    headers: HeaderMap,
    body: String,
}

impl Bench {
    fn root(&self) -> String {
        format!("/base{SITES}{}/{HOST}", self.pass)
    }

    fn opened(&self) -> usize {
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
    async fn get(&self, path: &str, head: &str, body: &str) -> Shown {
        self.answer(head, body);
        let uri = format!("{SITES}{}/{HOST}{path}", self.pass);
        self.send(Request::get(uri), "").await
    }

    fn answer(&self, head: &str, body: &str) {
        self.site.answers.lock().unwrap().push_back(format!(
            "HTTP/1.1 {head}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        ));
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
        r#"<a href="about:blank#blocked">m<"#.to_owned(),
        r#"src="about:blank#blocked""#.to_owned(),
        format!(r#"srcset="{root}/dir/a.png 1x, {root}/b.png 2x""#),
        format!(r#"action="{root}/dir/login""#),
        format!(r#"action="{root}/.weaver-leave/other.i2p/f""#),
        format!(r#"<object data="{root}/dir/o.bin""#),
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
        "",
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
    assert_eq!(
        one(header::CONTENT_SECURITY_POLICY),
        format!(
            "sandbox allow-scripts allow-forms allow-downloads; \
             default-src {site} 'unsafe-inline' 'unsafe-eval' data: blob:; \
             form-action {site}; frame-ancestors 'self'; base-uri 'none'"
        )
    );
    assert_eq!(one(header::X_FRAME_OPTIONS), "SAMEORIGIN");
    assert_eq!(one(header::X_CONTENT_TYPE_OPTIONS), "nosniff");
    assert_eq!(one(header::REFERRER_POLICY), "no-referrer");
    assert_eq!(one(header::CACHE_CONTROL), "no-store");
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
async fn a_torrent_file_is_a_download() {
    let bench = bench().await;
    let kind = "200 OK\r\nContent-Type: application/x-bittorrent";
    let shown = bench.get("/a", kind, "d4:infoe").await;
    assert_eq!(shown.headers[header::CONTENT_DISPOSITION], "attachment");
    assert_eq!(shown.body, "d4:infoe");
    let named = "attachment; filename=\"a.torrent\"";
    let head = format!("{kind}\r\nContent-Disposition: {named}");
    let shown = bench.get("/a", &head, "d4:infoe").await;
    assert_eq!(shown.headers[header::CONTENT_DISPOSITION], named);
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
        shown
            .body
            .contains(r#"postMessage({"host":"other.i2p","path":"/a?b=%3C/script"}, "*")"#),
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
        .revoke_browser_session(&token_hash(token), Utc::now().timestamp())
        .unwrap();
    bench.refused(format!("{SITES}{pass}/{HOST}/")).await;
    assert!(bench.passes.holder(&pass, HOST).is_none());
}

#[tokio::test]
async fn wrong_passes_are_limited() {
    let bench = bench().await;
    let wrong = format!("{SITES}wrong/{HOST}/");
    let mut refusals = 0;
    // The bound is the logins'.
    while bench.send(Request::get(&wrong), "").await.status == StatusCode::NOT_FOUND {
        refusals += 1;
    }
    assert!(refusals > 0);
    let right = format!("{SITES}{}/{HOST}/", bench.pass);
    let shown = bench.send(Request::get(right), "").await;
    assert_eq!(shown.status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(bench.opened(), 0);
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
    let now = Utc::now();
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
    let later = now + chrono::TimeDelta::seconds(61);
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
