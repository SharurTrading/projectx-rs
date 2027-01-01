// SPDX-FileCopyrightText: 2026 Kevin Monaghan
// SPDX-License-Identifier: MIT-0

//! Connection-limit probe: one deliberate live run, and loopback tests of the probe itself.
//!
//! The client reports the refusal as `ConnectionRateLimited` and keeps none of
//! its headers, so after the client is refused the probe repeats the upgrade
//! once by itself to record them. It never subscribes, because a subscribe is
//! what takes the market stream from another session.

use std::time::Duration;

use data_encoding::BASE64;
use futures_util::StreamExt as _;
use httpmock::prelude::*;
use projectx_client::{Client, Credentials, Endpoints, Hub, RealtimeClient, RealtimeError};
use reqwest::{StatusCode, header};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::{TcpListener, TcpStream},
};
use tokio_tungstenite::{accept_async, tungstenite::Message};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const CONNECT_SPACING: Duration = Duration::from_millis(250);

/// What the probe saw at the limit.
#[derive(Debug)]
struct Observation {
    accepted_connections: usize,
    still_open: usize,
    answer: UpgradeAnswer,
}

/// How one raw upgrade was answered. Holds no credential: the body is never
/// read, and only `Retry-After` keeps its value.
#[derive(Debug)]
struct UpgradeAnswer {
    status: StatusCode,
    retry_after: Option<String>,
    header_names: Vec<String>,
}

/// Opens market hubs until one is refused, records the refusal, then closes them all.
async fn probe_connection_limit(
    endpoints: Endpoints,
    user_name: &str,
    api_key: &str,
    max_connections: usize,
) -> Result<Observation, String> {
    let credentials = Credentials::new(user_name, api_key)
        .map_err(|error| format!("credential shape is invalid: {error}"))?;
    let client = Client::builder(credentials)
        .endpoints(endpoints.clone())
        .build()
        .map_err(|error| format!("client configuration failed: {error}"))?;
    client
        .authenticate()
        .await
        .map_err(|error| format!("authentication failed: {error}"))?;
    // The client exposes no token, so the raw request needs its own login. It
    // must match the client's real-time transport: the hub host prefers HTTP/2,
    // which drops the upgrade headers and is answered with HTTP 400.
    let http = reqwest::Client::builder()
        .no_proxy()
        .retry(reqwest::retry::never())
        .http1_only()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(REQUEST_TIMEOUT)
        .build()
        .map_err(|error| format!("probe HTTP client failed: {error}"))?;
    let token = raw_login(&http, &endpoints, user_name, api_key).await?;

    let mut held = Vec::new();
    let refused = hold_until_refused(&client, &mut held, max_connections).await;
    let outcome = match refused {
        Ok(()) => {
            let still_open = held.iter().filter(|hub| hub.is_connected()).count();
            raw_upgrade(&http, &endpoints, &token)
                .await
                .map(|answer| Observation {
                    accepted_connections: held.len(),
                    still_open,
                    answer,
                })
        }
        Err(error) => Err(error),
    };

    // Every held connection is released whatever the outcome was.
    let mut close_failures = 0_usize;
    for hub in &held {
        if hub.disconnect().await.is_err() {
            close_failures += 1;
        }
    }
    match (outcome, close_failures) {
        (outcome, 0) => outcome,
        (outcome, failures) => Err(format!(
            "{failures} held connections did not close cleanly; outcome: {outcome:?}"
        )),
    }
}

async fn hold_until_refused(
    client: &Client,
    held: &mut Vec<RealtimeClient>,
    max_connections: usize,
) -> Result<(), String> {
    while held.len() < max_connections {
        let hub = client.realtime(Hub::Market);
        match hub.connect().await {
            Ok(()) => held.push(hub),
            Err(RealtimeError::ConnectionRateLimited) => return Ok(()),
            Err(error) => {
                return Err(format!(
                    "connection {} failed without a limit refusal: {error}",
                    held.len() + 1
                ));
            }
        }
        tokio::time::sleep(CONNECT_SPACING).await;
    }
    Err(format!("no refusal within {max_connections} connections"))
}

async fn raw_login(
    http: &reqwest::Client,
    endpoints: &Endpoints,
    user_name: &str,
    api_key: &str,
) -> Result<String, String> {
    let url = join(endpoints.api_base(), "api/Auth/loginKey")?;
    let response: Value = http
        .post(url)
        .json(&json!({"userName": user_name, "apiKey": api_key}))
        .send()
        .await
        .map_err(|error| format!("probe login failed: {}", error.without_url()))?
        .json()
        .await
        .map_err(|error| format!("probe login did not decode: {}", error.without_url()))?;
    response
        .get("token")
        .and_then(Value::as_str)
        .filter(|token| {
            !token.is_empty()
                && response.get("success") == Some(&Value::Bool(true))
                && response.get("errorCode").and_then(Value::as_i64) == Some(0)
        })
        .map(ToOwned::to_owned)
        .ok_or_else(|| "probe login was not accepted".to_owned())
}

/// Sends one market-hub upgrade and records how it was answered.
async fn raw_upgrade(
    http: &reqwest::Client,
    endpoints: &Endpoints,
    token: &str,
) -> Result<UpgradeAnswer, String> {
    let mut url = join(endpoints.realtime_base(), "hubs/market")?;
    url.query_pairs_mut().append_pair("access_token", token);
    // RFC 6455 asks for 16 bytes here. The value is a nonce, not a secret.
    let nonce = BASE64.encode(b"projectx-probe-1");
    let response = http
        .get(url)
        .version(reqwest::Version::HTTP_11)
        .header(header::CONNECTION, "Upgrade")
        .header(header::UPGRADE, "websocket")
        .header(header::SEC_WEBSOCKET_VERSION, "13")
        .header(header::SEC_WEBSOCKET_KEY, nonce)
        .send()
        .await
        .map_err(|error| format!("probe upgrade failed: {}", error.without_url()))?;
    let status = response.status();
    let retry_after = response
        .headers()
        .get(header::RETRY_AFTER)
        .map(|value| String::from_utf8_lossy(value.as_bytes()).into_owned());
    let header_names = response
        .headers()
        .keys()
        .map(|name| name.as_str().to_owned())
        .collect();
    Ok(UpgradeAnswer {
        status,
        retry_after,
        header_names,
    })
}

fn join(base: &str, path: &str) -> Result<url::Url, String> {
    url::Url::parse(base)
        .and_then(|base| base.join(path))
        .map_err(|error| format!("probe endpoint is invalid: {error}"))
}

#[cfg(feature = "live-tests")]
#[tokio::test]
#[ignore = "deliberately exceeds the market-hub connection limit of a real ProjectX login"]
async fn records_the_connection_limit_refusal() {
    // A safety stop, not a claim about the provider's limit.
    const MAX_CONNECTIONS: usize = 32;
    let user_name = std::env::var("PROJECTX_USERNAME")
        .unwrap_or_else(|_| panic!("PROJECTX_USERNAME must be supplied deliberately"));
    let api_key = std::env::var("PROJECTX_API_KEY")
        .unwrap_or_else(|_| panic!("PROJECTX_API_KEY must be supplied deliberately"));

    let observed =
        probe_connection_limit(Endpoints::topstepx(), &user_name, &api_key, MAX_CONNECTIONS)
            .await
            .unwrap_or_else(|error| panic!("connection-limit probe failed: {error}"));

    println!("{observed:#?}");
    assert_eq!(observed.answer.status, StatusCode::TOO_MANY_REQUESTS);
}

/// Accepts `limit` market hubs, then refuses `refusals` upgrades with HTTP 429.
async fn serve_limited_hub(listener: TcpListener, limit: usize, refusals: usize) {
    let mut held = Vec::new();
    for _ in 0..limit {
        let (stream, _) = listener
            .accept()
            .await
            .unwrap_or_else(|error| panic!("fixture hub must accept: {error}"));
        held.push(tokio::spawn(serve_held_hub(stream)));
    }
    for _ in 0..refusals {
        let (stream, _) = listener
            .accept()
            .await
            .unwrap_or_else(|error| panic!("fixture refusal must accept: {error}"));
        refuse_upgrade(stream).await;
    }
    for hub in held {
        hub.await
            .unwrap_or_else(|error| panic!("fixture hub must join: {error}"));
    }
}

async fn serve_held_hub(stream: TcpStream) {
    use futures_util::SinkExt as _;

    let mut socket = accept_async(stream)
        .await
        .unwrap_or_else(|error| panic!("fixture hub must upgrade: {error}"));
    let Some(Ok(Message::Text(_))) = socket.next().await else {
        panic!("fixture hub must receive the SignalR handshake");
    };
    socket
        .send(Message::Text("{}\u{001e}".into()))
        .await
        .unwrap_or_else(|error| panic!("fixture handshake must send: {error}"));
    while let Some(Ok(message)) = socket.next().await {
        assert!(
            !matches!(&message, Message::Text(text) if text.contains("\"type\":1")),
            "the probe must never invoke anything"
        );
    }
}

async fn refuse_upgrade(mut stream: TcpStream) {
    let mut request = Vec::new();
    let mut chunk = [0_u8; 1_024];
    while !request.windows(4).any(|window| window == b"\r\n\r\n") {
        let read = stream
            .read(&mut chunk)
            .await
            .unwrap_or_else(|error| panic!("fixture request must read: {error}"));
        assert_ne!(read, 0, "fixture request ended before its headers");
        request.extend_from_slice(&chunk[..read]);
    }
    assert!(request.starts_with(b"GET /hubs/market?"));
    // The echoed token must not reach the record.
    stream
        .write_all(
            b"HTTP/1.1 429 Too Many Requests\r\nretry-after: 7\r\ncontent-length: 31\r\nconnection: close\r\n\r\nlimit for probe-synthetic-token",
        )
        .await
        .unwrap_or_else(|error| panic!("fixture refusal must write: {error}"));
}

async fn fixture_endpoints(http: &MockServer) -> (Endpoints, TcpListener) {
    http.mock_async(|when, then| {
        when.method(POST)
            .path("/api/Auth/loginKey")
            .json_body(json!({"userName": "synthetic-user", "apiKey": "synthetic-key"}));
        then.status(200).json_body(json!({
            "success": true,
            "errorCode": 0,
            "token": "probe-synthetic-token"
        }));
    })
    .await;
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|error| panic!("fixture listener must bind: {error}"));
    let address = listener
        .local_addr()
        .unwrap_or_else(|error| panic!("fixture listener must have an address: {error}"));
    let endpoints = Endpoints::custom(&http.base_url(), &format!("http://{address}"))
        .unwrap_or_else(|error| panic!("fixture endpoints must be valid: {error}"));
    (endpoints, listener)
}

#[tokio::test]
async fn probe_records_the_refusal_and_closes_every_connection() {
    let http = MockServer::start_async().await;
    let (endpoints, listener) = fixture_endpoints(&http).await;
    let server = tokio::spawn(serve_limited_hub(listener, 3, 2));

    let observed = probe_connection_limit(endpoints, "synthetic-user", "synthetic-key", 8)
        .await
        .unwrap_or_else(|error| panic!("probe must record the refusal: {error}"));

    assert_eq!(observed.accepted_connections, 3);
    assert_eq!(observed.still_open, 3);
    assert_eq!(observed.answer.status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(observed.answer.retry_after.as_deref(), Some("7"));
    assert!(
        observed
            .answer
            .header_names
            .iter()
            .any(|name| name == "retry-after")
    );
    assert!(!format!("{observed:?}").contains("probe-synthetic-token"));
    // The fixture joins only after every held connection has closed.
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .unwrap_or_else(|_| panic!("every held connection must close"))
        .unwrap_or_else(|error| panic!("fixture server must join: {error}"));
}

#[tokio::test]
async fn probe_stops_at_its_cap_and_closes_every_connection() {
    let http = MockServer::start_async().await;
    let (endpoints, listener) = fixture_endpoints(&http).await;
    let server = tokio::spawn(serve_limited_hub(listener, 2, 0));

    let outcome = probe_connection_limit(endpoints, "synthetic-user", "synthetic-key", 2).await;

    assert!(matches!(outcome, Err(error) if error == "no refusal within 2 connections"));
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .unwrap_or_else(|_| panic!("every held connection must close"))
        .unwrap_or_else(|error| panic!("fixture server must join: {error}"));
}

#[tokio::test]
async fn probe_names_a_rejected_login_and_opens_nothing() {
    let http = MockServer::start_async().await;
    http.mock_async(|when, then| {
        when.method(POST).path("/api/Auth/loginKey");
        then.status(200)
            .json_body(json!({"success": false, "errorCode": 3, "token": null}));
    })
    .await;
    // Nothing listens on the hub address: a connection attempt would fail differently.
    let endpoints = Endpoints::custom(&http.base_url(), "http://127.0.0.1:1")
        .unwrap_or_else(|error| panic!("fixture endpoints must be valid: {error}"));

    let outcome = probe_connection_limit(endpoints, "synthetic-user", "synthetic-key", 2).await;

    assert!(matches!(outcome, Err(error) if error.contains("InvalidCredentials")));
}
