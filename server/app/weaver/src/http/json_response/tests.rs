// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use axum::body::to_bytes;
use axum::http::HeaderMap;
use graphql_turbo::{CacheControl, Name, ServerError, Value};

use super::*;

// A JSON body is byte for byte what serde_json writes of the same tree. A
// body of another kind passes.
#[track_caller]
pub(in crate::http) fn written_as_before(body: &[u8]) {
    if !matches!(body.first(), Some(b'{' | b'[')) {
        return;
    }
    let Ok(tree) = serde_json::from_slice::<serde_json::Value>(body) else {
        return;
    };
    assert_eq!(std::str::from_utf8(body).unwrap(), tree.to_string());
}

async fn parts(response: Response) -> (StatusCode, HeaderMap, Vec<u8>) {
    let (head, body) = response.into_parts();
    let body = to_bytes(body, usize::MAX).await.unwrap();
    (head.status, head.headers, body.to_vec())
}

const TEXTS: [&str; 6] = [
    "",
    "Show \"1\" \\ /",
    "line\nbreak\ttab\r\u{8}\u{c}\u{1}\u{7f}",
    "\u{2028}\u{2029}</script>",
    "\u{e9}\u{4e2d}\u{1f600}",
    "a name longer than one vector register holds, with its \"quote\" late",
];

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct Shape {
    text: &'static str,
    whole: u64,
    signed: i64,
    double: f64,
    single: f32,
    absent: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    left_out: Option<u8>,
    list: Vec<(bool, &'static str)>,
}

fn shapes() -> Vec<Shape> {
    let doubles = [
        0.0,
        -1.0,
        0.1,
        1e16,
        1.5e300,
        5e-324,
        123_456_789.123,
        f64::NAN,
    ];
    TEXTS
        .into_iter()
        .cycle()
        .zip(doubles)
        .enumerate()
        .map(|(index, (text, double))| Shape {
            text,
            whole: u64::MAX >> (index * 7),
            signed: i64::MIN >> (index * 7),
            double,
            single: double as f32,
            absent: None,
            left_out: (index % 2 == 0).then_some(7),
            list: vec![(index % 2 == 0, text); index],
        })
        .collect()
}

#[tokio::test]
async fn an_answer_is_what_the_library_answers() {
    let shapes = shapes();
    assert_eq!(
        parts(JsonResponse(&shapes).into_response()).await,
        parts(axum::Json(&shapes).into_response()).await
    );
    for shape in &shapes {
        assert_eq!(
            parts((StatusCode::ACCEPTED, JsonResponse(shape)).into_response()).await,
            parts((StatusCode::ACCEPTED, axum::Json(shape)).into_response()).await
        );
    }
}

struct Unwritable;

impl Serialize for Unwritable {
    fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
        Err(serde::ser::Error::custom("no form"))
    }
}

#[tokio::test]
async fn an_answer_that_cannot_be_written_is_a_server_error() {
    let (status, headers, _) = parts(JsonResponse(Unwritable).into_response()).await;
    let (old_status, old_headers, _) = parts(axum::Json(Unwritable).into_response()).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(
        (status, headers.get(header::CONTENT_TYPE)),
        (old_status, old_headers.get(header::CONTENT_TYPE))
    );
}

fn answers() -> Vec<graphql_turbo::Response> {
    let answer = || {
        let rows = TEXTS.map(|text| {
            Value::Object(
                [
                    (Name::new("name"), Value::from(text)),
                    (Name::new("bytes"), Value::from(u64::MAX)),
                    (Name::new("ratio"), Value::try_from(1.25).unwrap()),
                    (Name::new("none"), Value::Null),
                ]
                .into_iter()
                .collect(),
            )
        });
        graphql_turbo::Response::new(Value::List(rows.into()))
    };
    let refused = ServerError::new(TEXTS[1], Some(graphql_turbo::Pos { line: 3, column: 9 }))
        .with_path(vec![
            graphql_turbo::PathSegment::Field("jobs".to_string()),
            graphql_turbo::PathSegment::Index(2),
        ]);
    let kept = CacheControl {
        public: false,
        max_age: 60,
    };
    let mut headers = HeaderMap::new();
    headers.append(header::SET_COOKIE, HeaderValue::from_static("a=1"));
    headers.append(header::SET_COOKIE, HeaderValue::from_static("b=2"));
    headers.insert(header::VARY, HeaderValue::from_static("Cookie"));
    let mut partly = answer().cache_control(kept);
    partly.errors.push(refused.clone());
    vec![
        graphql_turbo::Response::default(),
        answer(),
        answer().cache_control(kept),
        answer()
            .http_headers(headers)
            .extension("cost", Value::from(5)),
        graphql_turbo::Response::from_errors(vec![refused]),
        partly,
    ]
}

// The text is the library's. The status and the headers are the released ones:
// the library chooses its own by what the request accepts.
#[tokio::test]
async fn a_graphql_answer_is_what_the_library_answers() {
    let headers: [&[(_, &str)]; 6] = [
        &[],
        &[],
        &[(header::CACHE_CONTROL, "max-age=60, private")],
        &[
            (header::SET_COOKIE, "a=1"),
            (header::SET_COOKIE, "b=2"),
            (header::VARY, "Cookie"),
        ],
        &[],
        &[],
    ];
    assert_eq!(answers().len(), headers.len());
    for ((answer, theirs), set) in answers().into_iter().zip(answers()).zip(headers) {
        let mut want = HeaderMap::new();
        want.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/graphql-response+json"),
        );
        for (name, value) in set {
            want.append(name, HeaderValue::from_static(value));
        }
        let (_, _, body) =
            parts(graphql_turbo_axum::GraphQLResponse::from(theirs).into_response()).await;
        assert_eq!(
            parts(GraphqlResponse(answer).into_response()).await,
            (StatusCode::OK, want, body)
        );
    }
}
