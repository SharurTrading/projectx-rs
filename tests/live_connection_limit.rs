// SPDX-FileCopyrightText: 2026 Kevin Monaghan
// SPDX-License-Identifier: MIT-0

//! Connection-limit probe: one deliberate live run, and loopback tests of the probe itself.
//!
//! The client reports the refusal as `ConnectionRateLimited` and keeps none of
//! its headers, so after the client is refused the probe repeats the upgrade
//! once by itself to record them. It never subscribes, because a subscribe is
//! what takes the market stream from another session.

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use data_encoding::BASE64;
use futures_util::{SinkExt as _, StreamExt as _};
use httpmock::prelude::*;
use projectx_client::{Client, Credentials, Endpoints, Hub, RealtimeClient, RealtimeError};
use reqwest::{StatusCode, header};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::{TcpListener, TcpStream},
};
use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const CONNECT_SPACING: Duration = Duration::from_millis(250);

/// What the probe saw at the limit.
#[derive(Debug)]
struct Observation {
    accepted_connections: usize,
    /// Sampled at the refusal. It says nothing about what happens afterwards.
    open_when_refused: usize,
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
            let open_when_refused = held.iter().filter(|hub| hub.is_connected()).count();
            raw_upgrade(&http, &endpoints, &token)
                .await
                .map(|answer| Observation {
                    accepted_connections: held.len(),
                    open_when_refused,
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
    let code = response.get("errorCode").and_then(Value::as_i64);
    response
        .get("token")
        .and_then(Value::as_str)
        .filter(|token| {
            !token.is_empty()
                && response.get("success") == Some(&Value::Bool(true))
                && code == Some(0)
        })
        .map(ToOwned::to_owned)
        .ok_or_else(|| format!("probe login was not accepted (errorCode: {code:?})"))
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
    // Running every ignored test must not be enough to exceed the limit.
    assert_eq!(
        std::env::var("PROJECTX_EXCEED_CONNECTION_LIMIT").as_deref(),
        Ok("true"),
        "PROJECTX_EXCEED_CONNECTION_LIMIT must be exactly `true` to run this probe"
    );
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

/// How the fixture hub answers one connection.
#[derive(Clone, Copy)]
enum Reply {
    /// Accepts it and holds it until the client closes it.
    Hold,
    /// Accepts it, then ends it when the next connection arrives. Ending it at
    /// once would let the watchdog's first tick reopen it.
    End,
    /// Answers the upgrade with HTTP 429.
    Refuse,
    /// Reads the upgrade and hangs up without an answer.
    HangUp,
}

/// Answers one connection per reply, then waits until every held one has ended.
/// `closes` counts the connections the client closed with a close frame.
async fn serve_hub(listener: TcpListener, replies: &'static [Reply], closes: Arc<AtomicUsize>) {
    let mut held = Vec::new();
    let mut ending: Option<WebSocketStream<TcpStream>> = None;
    for reply in replies {
        let (stream, _) = listener
            .accept()
            .await
            .unwrap_or_else(|error| panic!("fixture hub must accept: {error}"));
        if let Some(mut socket) = ending.take() {
            socket
                .close(None)
                .await
                .unwrap_or_else(|error| panic!("fixture hub must close: {error}"));
        }
        match reply {
            Reply::Hold => held.push(tokio::spawn(hold_hub(stream, Arc::clone(&closes)))),
            Reply::End => ending = Some(accept_hub(stream).await),
            Reply::Refuse => {
                let mut stream = read_upgrade(stream).await;
                // The echoed token must not reach the record.
                stream
                    .write_all(
                        b"HTTP/1.1 429 Too Many Requests\r\nretry-after: 7\r\ncontent-length: 31\r\nconnection: close\r\n\r\nlimit for probe-synthetic-token",
                    )
                    .await
                    .unwrap_or_else(|error| panic!("fixture refusal must write: {error}"));
            }
            Reply::HangUp => drop(read_upgrade(stream).await),
        }
    }
    for hub in held {
        hub.await
            .unwrap_or_else(|error| panic!("fixture hub must join: {error}"));
    }
}

async fn accept_hub(stream: TcpStream) -> WebSocketStream<TcpStream> {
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
    socket
}

async fn hold_hub(stream: TcpStream, closes: Arc<AtomicUsize>) {
    let mut socket = accept_hub(stream).await;
    while let Some(Ok(message)) = socket.next().await {
        match message {
            Message::Close(_) => {
                closes.fetch_add(1, Ordering::AcqRel);
            }
            Message::Text(text) => assert!(
                !text.contains("\"type\":1"),
                "the probe must never invoke anything"
            ),
            _ => {}
        }
    }
}

async fn read_upgrade(mut stream: TcpStream) -> TcpStream {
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
    stream
}

/// Runs the probe against a fixture hub that gives `replies`. Returns what the
/// probe reported and how many connections it had closed by then.
async fn probe_fixture(
    replies: &'static [Reply],
    max_connections: usize,
) -> (Result<Observation, String>, usize) {
    let http = MockServer::start_async().await;
    let (endpoints, listener) = fixture_endpoints(&http).await;
    let close_count = Arc::new(AtomicUsize::new(0));
    let server = tokio::spawn(serve_hub(listener, replies, Arc::clone(&close_count)));

    let outcome = probe_connection_limit(
        endpoints,
        "synthetic-user",
        "synthetic-key",
        max_connections,
    )
    .await;
    let closed = close_count.load(Ordering::Acquire);

    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .unwrap_or_else(|_| panic!("every fixture connection must end"))
        .unwrap_or_else(|error| panic!("fixture server must join: {error}"));
    (outcome, closed)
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
    use Reply::{Hold, Refuse};

    let (outcome, closed) = probe_fixture(&[Hold, Hold, Hold, Refuse, Refuse], 8).await;

    let observed = outcome.unwrap_or_else(|error| panic!("probe must record the refusal: {error}"));
    assert_eq!(observed.accepted_connections, 3);
    assert_eq!(observed.open_when_refused, 3);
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
    assert_eq!(closed, 3);
}

#[tokio::test]
async fn probe_does_not_count_a_connection_the_provider_ended() {
    use Reply::{End, Hold, Refuse};

    let (outcome, closed) = probe_fixture(&[End, Hold, Refuse, Refuse], 8).await;

    let observed = outcome.unwrap_or_else(|error| panic!("probe must record the refusal: {error}"));
    assert_eq!(observed.accepted_connections, 2);
    assert_eq!(observed.open_when_refused, 1);
    assert_eq!(closed, 1);
}

#[tokio::test]
async fn probe_stops_at_its_cap_and_closes_every_connection() {
    let (outcome, closed) = probe_fixture(&[Reply::Hold, Reply::Hold], 2).await;

    assert!(matches!(outcome, Err(error) if error == "no refusal within 2 connections"));
    assert_eq!(closed, 2);
}

#[tokio::test]
async fn probe_keeps_the_token_out_of_a_failed_upgrade_error() {
    use Reply::{HangUp, Hold, Refuse};

    let (outcome, closed) = probe_fixture(&[Hold, Refuse, HangUp], 8).await;

    let Err(error) = outcome else {
        panic!("an unanswered upgrade must fail the probe");
    };
    assert!(error.starts_with("probe upgrade failed"), "{error}");
    assert!(!error.contains("probe-synthetic-token"));
    assert_eq!(closed, 1);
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
