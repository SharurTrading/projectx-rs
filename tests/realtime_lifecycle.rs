// SPDX-FileCopyrightText: 2026 Kevin Monaghan
// SPDX-License-Identifier: MIT-0

//! Public real-time lifecycle tests using synthetic local fixtures.

use std::time::Duration;

use futures_util::{SinkExt as _, StreamExt as _};
use httpmock::prelude::*;
use projectx_client::{
    AccountId, Client, ContractId, Credentials, Endpoints, Hub, RealtimeError, RealtimeEvent,
    SignalRInvocation,
};
use serde_json::{Value, json};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
};
use tokio_tungstenite::{
    WebSocketStream, accept_hdr_async,
    tungstenite::{Message, handshake::server::Request},
};

const TERMINATOR: char = '\u{001e}';

fn fixture_client(http: &MockServer, realtime_address: std::net::SocketAddr) -> Client {
    fixture_builder(http, realtime_address)
        .build()
        .unwrap_or_else(|error| panic!("fixture client must build: {error}"))
}

fn fixture_builder(
    http: &MockServer,
    realtime_address: std::net::SocketAddr,
) -> projectx_client::ClientBuilder {
    let credentials = Credentials::new("synthetic-user", "synthetic-key")
        .unwrap_or_else(|error| panic!("synthetic credentials must be valid: {error}"));
    let endpoints = Endpoints::custom(&http.base_url(), &format!("http://{realtime_address}"))
        .unwrap_or_else(|error| panic!("fixture endpoints must be valid: {error}"));
    Client::builder(credentials).endpoints(endpoints)
}

// `accept_hdr_async` fixes the callback's large HTTP response error type; this
// helper cannot narrow the third-party signature.
#[allow(clippy::result_large_err)]
async fn accept_socket(listener: &TcpListener) -> (WebSocketStream<tokio::net::TcpStream>, String) {
    let (stream, _) = listener
        .accept()
        .await
        .unwrap_or_else(|error| panic!("fixture socket must accept: {error}"));
    let (uri_tx, uri_rx) = oneshot::channel();
    let mut uri_tx = Some(uri_tx);
    let socket = accept_hdr_async(stream, move |request: &Request, response| {
        if let Some(sender) = uri_tx.take() {
            let _ = sender.send(request.uri().to_string());
        }
        Ok(response)
    })
    .await
    .unwrap_or_else(|error| panic!("fixture websocket must upgrade: {error}"));
    let uri = uri_rx
        .await
        .unwrap_or_else(|error| panic!("fixture URI must arrive: {error}"));
    (socket, uri)
}

async fn complete_handshake(socket: &mut WebSocketStream<tokio::net::TcpStream>) {
    let Some(Ok(Message::Text(handshake))) = socket.next().await else {
        panic!("fixture must receive the SignalR handshake");
    };
    assert_eq!(
        handshake.as_str(),
        "{\"protocol\":\"json\",\"version\":1}\u{001e}"
    );
    socket
        .send(Message::Text("{}\u{001e}".into()))
        .await
        .unwrap_or_else(|error| panic!("fixture handshake response must send: {error}"));
}

fn has_token(uri: &str, expected: &str) -> bool {
    url::Url::parse(&format!("ws://fixture{uri}"))
        .ok()
        .and_then(|url| {
            url.query_pairs()
                .find(|(key, _)| key == "access_token")
                .map(|(_, value)| value == expected)
        })
        .unwrap_or(false)
}

async fn authenticate_fixture(client: &Client) {
    client
        .authenticate()
        .await
        .unwrap_or_else(|error| panic!("fixture login must succeed: {error}"));
}

async fn wait_for_client_close(socket: &mut WebSocketStream<tokio::net::TcpStream>) -> bool {
    while let Some(message) = socket.next().await {
        match message {
            Ok(Message::Close(_)) => {
                socket
                    .flush()
                    .await
                    .unwrap_or_else(|error| panic!("close response must flush: {error}"));
                return true;
            }
            Err(_) => return false,
            Ok(_) => {}
        }
    }
    false
}

fn spawn_reconnect_server(
    listener: TcpListener,
    close_first_rx: oneshot::Receiver<()>,
) -> tokio::task::JoinHandle<(String, String)> {
    tokio::spawn(async move {
        let (mut first, first_uri) = accept_socket(&listener).await;
        complete_handshake(&mut first).await;
        close_first_rx
            .await
            .unwrap_or_else(|error| panic!("fixture close signal must arrive: {error}"));
        first
            .close(None)
            .await
            .unwrap_or_else(|error| panic!("fixture first socket must close: {error}"));

        let (mut second, second_uri) = accept_socket(&listener).await;
        complete_handshake(&mut second).await;
        while let Some(message) = second.next().await {
            match message {
                Ok(Message::Text(frame)) => {
                    let payload: Value = serde_json::from_str(frame.trim_end_matches(TERMINATOR))
                        .unwrap_or_else(|error| panic!("invocation must be JSON: {error}"));
                    if let Some(invocation_id) = payload.get("invocationId").and_then(Value::as_str)
                    {
                        second
                            .send(Message::Text(
                                format!(
                                    "{}{}",
                                    json!({"type": 3, "invocationId": invocation_id}),
                                    TERMINATOR
                                )
                                .into(),
                            ))
                            .await
                            .unwrap_or_else(|error| {
                                panic!("fixture completion must send: {error}")
                            });
                    }
                }
                Ok(Message::Close(_)) => {
                    second
                        .flush()
                        .await
                        .unwrap_or_else(|error| panic!("close response must flush: {error}"));
                    break;
                }
                Err(_) => break,
                Ok(_) => {}
            }
        }
        (first_uri, second_uri)
    })
}

fn spawn_uncompleted_invocation_server(
    listener: TcpListener,
    seen_tx: oneshot::Sender<()>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let (mut socket, _) = accept_socket(&listener).await;
        complete_handshake(&mut socket).await;
        let mut seen_tx = Some(seen_tx);
        while let Some(message) = socket.next().await {
            match message {
                Ok(Message::Text(frame)) => {
                    let payload: Value = serde_json::from_str(frame.trim_end_matches(TERMINATOR))
                        .unwrap_or_else(|error| panic!("invocation fixture must be JSON: {error}"));
                    if payload.get("target").and_then(Value::as_str) == Some("Healthy") {
                        let completion =
                            json!({"type": 3, "invocationId": payload["invocationId"]});
                        socket
                            .send(Message::Text(format!("{completion}{TERMINATOR}").into()))
                            .await
                            .unwrap_or_else(|error| {
                                panic!("healthy completion must send: {error}")
                            });
                    }
                    if payload.get("type").and_then(Value::as_u64) == Some(1)
                        && let Some(seen_tx) = seen_tx.take()
                    {
                        seen_tx
                            .send(())
                            .unwrap_or_else(|()| panic!("invocation signal must send"));
                    }
                }
                Ok(Message::Close(_)) => {
                    socket
                        .flush()
                        .await
                        .unwrap_or_else(|error| panic!("close response must flush: {error}"));
                    break;
                }
                Err(_) => break,
                Ok(_) => {}
            }
        }
    })
}

#[tokio::test]
async fn reconnect_snapshots_rotated_token_and_requires_subscription_replay() {
    let http = MockServer::start_async().await;
    let _login = http
        .mock_async(|when, then| {
            when.method(POST).path("/api/Auth/loginKey");
            then.status(200).json_body(json!({
                "success": true,
                "errorCode": 0,
                "token": "initial-synthetic-token+/="
            }));
        })
        .await;
    let _validate = http
        .mock_async(|when, then| {
            when.method(POST).path("/api/Auth/validate");
            then.status(200).json_body(json!({
                "success": true,
                "errorCode": 0,
                "newToken": "rotated/synthetic-token=="
            }));
        })
        .await;

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|error| panic!("fixture listener must bind: {error}"));
    let address = listener
        .local_addr()
        .unwrap_or_else(|error| panic!("fixture listener must have an address: {error}"));
    let (close_first_tx, close_first_rx) = oneshot::channel();
    let server = spawn_reconnect_server(listener, close_first_rx);

    let client = fixture_client(&http, address);
    client
        .authenticate()
        .await
        .unwrap_or_else(|error| panic!("fixture login must succeed: {error}"));
    let realtime = client.realtime(Hub::Market);
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("event receiver must be available once"));
    realtime
        .connect()
        .await
        .unwrap_or_else(|error| panic!("initial websocket must connect: {error}"));
    assert!(matches!(
        events.recv().await,
        Some(RealtimeEvent::Connected)
    ));

    let old_session = realtime
        .session()
        .unwrap_or_else(|e| panic!("old session: {e}"));
    client
        .validate_session()
        .await
        .unwrap_or_else(|error| panic!("fixture token rotation must succeed: {error}"));
    close_first_tx
        .send(())
        .unwrap_or_else(|()| panic!("fixture close signal must send"));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), events.recv()).await,
        Ok(Some(RealtimeEvent::Disconnected))
    ));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(8), events.recv()).await,
        Ok(Some(RealtimeEvent::Reconnected))
    ));

    let contract = ContractId::new("CON.F.US.MNQ.M26")
        .unwrap_or_else(|error| panic!("fixture contract must be valid: {error}"));
    assert!(matches!(
        old_session.subscribe_contract_trades(&contract).await,
        Err(RealtimeError::StaleGeneration)
    ));
    assert_ne!(
        old_session.generation(),
        realtime
            .session()
            .unwrap_or_else(|e| panic!("new session: {e}"))
            .generation()
    );
    realtime
        .subscribe_contract_trades(&contract)
        .await
        .unwrap_or_else(|error| panic!("post-reconnect subscription must complete: {error}"));
    realtime
        .disconnect()
        .await
        .unwrap_or_else(|error| panic!("fixture websocket must disconnect: {error}"));
    let (first_uri, second_uri) = server
        .await
        .unwrap_or_else(|error| panic!("fixture server must join: {error}"));
    assert!(has_token(&first_uri, "initial-synthetic-token+/="));
    assert!(has_token(&second_uri, "rotated/synthetic-token=="));
}

#[tokio::test]
async fn real_time_connect_fails_closed_before_authentication() {
    let http = MockServer::start_async().await;
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|error| panic!("fixture listener must bind: {error}"));
    let address = listener
        .local_addr()
        .unwrap_or_else(|error| panic!("fixture listener must have an address: {error}"));
    let client = fixture_client(&http, address);
    let realtime = client.realtime(Hub::Market);
    assert!(matches!(
        realtime.connect().await,
        Err(RealtimeError::MissingAuthToken)
    ));
}

#[test]
fn invocation_decodes_exact_decimal_payload() {
    let invocation = SignalRInvocation::from_json(
        r#"{
            "type": 1,
            "target": "GatewayTrade",
            "arguments": [
                "CON.F.US.MNQ.M26",
                {
                    "symbolId": "F.US.MNQ",
                    "price": 0.1000000000000000000000000001,
                    "timestamp": "2026-01-01T00:00:00Z",
                    "type": 0,
                    "volume": 1
                }
            ]
        }"#,
    )
    .unwrap_or_else(|error| panic!("fixture JSON must decode: {error}"))
    .ok_or(RealtimeError::Protocol("missing invocation"))
    .unwrap_or_else(|error| panic!("fixture invocation must decode: {error}"));
    let trade: projectx_client::MarketTrade = invocation
        .decode()
        .unwrap_or_else(|error| panic!("fixture market trade must decode: {error}"));
    assert_eq!(trade.price.to_string(), "0.1000000000000000000000000001");
    assert_eq!(trade.trade_type, projectx_client::TradeLogType::Buy);
}

#[test]
fn invocation_decodes_documented_quote_with_exact_prices() {
    let invocation = SignalRInvocation::from_json(
        r#"{
            "type": 1,
            "target": "GatewayQuote",
            "arguments": [
                "CON.F.US.MNQ.M26",
                {
                    "symbol": "F.US.MNQ",
                    "symbolName": "/MNQ",
                    "lastPrice": 0.1000000000000000000000000001,
                    "bestBid": 0.1000000000000000000000000002,
                    "bestAsk": 0.1000000000000000000000000003,
                    "change": 1.25,
                    "changePercent": 0.5,
                    "open": 21000.25,
                    "high": 21100.50,
                    "low": 20900.75,
                    "volume": 12000,
                    "lastUpdated": "2026-01-01T00:00:00Z",
                    "timestamp": "2026-01-01T00:00:00Z"
                }
            ]
        }"#,
    )
    .unwrap_or_else(|error| panic!("fixture JSON must decode: {error}"))
    .ok_or(RealtimeError::Protocol("missing invocation"))
    .unwrap_or_else(|error| panic!("fixture invocation must decode: {error}"));
    let quote: projectx_client::MarketQuote = invocation
        .decode()
        .unwrap_or_else(|error| panic!("fixture market quote must decode: {error}"));

    assert_eq!(quote.raw_symbol.as_str(), "F.US.MNQ");
    assert_eq!(quote.symbol_name.as_deref(), Some("/MNQ"));
    assert_eq!(
        quote
            .last_price
            .as_ref()
            .map(ToString::to_string)
            .as_deref(),
        Some("0.1000000000000000000000000001")
    );
    assert_eq!(
        quote.best_bid.as_ref().map(ToString::to_string).as_deref(),
        Some("0.1000000000000000000000000002")
    );
    assert_eq!(
        quote.best_ask.as_ref().map(ToString::to_string).as_deref(),
        Some("0.1000000000000000000000000003")
    );
    assert_eq!(quote.volume, Some(12000));
    assert_eq!(
        quote.timestamp.map(|value| value.to_string()).as_deref(),
        Some("2026-01-01T00:00:00Z")
    );
}

const SPARSE_QUOTE_BATCH_JSON: &str = r#"{
            "type": 1,
            "target": "GatewayQuote",
            "arguments": [
                "CON.F.US.MNQ.M26",
                [
                    null,
                    {
                        "symbol": "F.US.MNQ",
                        "contract": "MNQM6",
                        "lastPrice": 21000.25,
                        "bestAsk": 21000.50,
                        "change": 25.50,
                        "changePercent": 0.14,
                        "volume": 12000,
                        "lastUpdated": "2026-01-01T00:00:00Z",
                        "timestamp": "2026-01-01T00:00:00Z"
                    },
                    {
                        "symbol": "F.US.MNQ",
                        "lastPrice": null,
                        "bestBid": null,
                        "bestAsk": 21000.50,
                        "change": null,
                        "changePercent": null,
                        "volume": null,
                        "lastUpdated": "2026-01-01T00:00:01Z",
                        "timestamp": "2026-01-01T00:00:01Z"
                    },
                    {
                        "symbol": "F.US.MNQ",
                        "lastPrice": 21000.25,
                        "bestBid": 21000.00,
                        "bestAsk": null,
                        "change": 25.50,
                        "changePercent": 0.14,
                        "volume": 12000,
                        "lastUpdated": "2026-01-01T00:00:02Z",
                        "timestamp": "2026-01-01T00:00:02Z"
                    },
                    {
                        "symbol": "F.US.MNQ",
                        "contract": "MNQM6",
                        "bestBid": 21000.00,
                        "lastUpdated": "2026-01-01T00:00:03Z",
                        "timestamp": "2026-01-01T00:00:03Z"
                    },
                    null
                ]
            ]
        }"#;

#[test]
fn invocation_batch_decodes_sparse_quotes_and_omits_null_padding() {
    let invocation = SignalRInvocation::from_json(SPARSE_QUOTE_BATCH_JSON)
        .unwrap_or_else(|error| panic!("fixture JSON must decode: {error}"))
        .ok_or(RealtimeError::Protocol("missing invocation"))
        .unwrap_or_else(|error| panic!("fixture invocation must decode: {error}"));
    let decoded = invocation.decode_batch::<projectx_client::MarketQuote>();
    let [missing_bid, null_bid, null_ask, missing_ask] = decoded.as_slice() else {
        panic!("fixture must omit null padding and produce exactly four quotes");
    };
    let missing_bid = missing_bid
        .as_ref()
        .unwrap_or_else(|error| panic!("missing-bid quote must decode: {error}"));
    let null_bid = null_bid
        .as_ref()
        .unwrap_or_else(|error| panic!("null-bid quote must decode: {error}"));
    let null_ask = null_ask
        .as_ref()
        .unwrap_or_else(|error| panic!("null-ask quote must decode: {error}"));
    let missing_ask = missing_ask
        .as_ref()
        .unwrap_or_else(|error| panic!("missing-ask quote must decode: {error}"));

    assert!(missing_bid.best_bid.is_none());
    assert_eq!(
        missing_bid
            .best_ask
            .as_ref()
            .map(ToString::to_string)
            .as_deref(),
        Some("21000.50")
    );
    assert!(null_bid.best_bid.is_none());
    assert_eq!(
        null_bid
            .best_ask
            .as_ref()
            .map(ToString::to_string)
            .as_deref(),
        Some("21000.50")
    );
    assert!(null_bid.last_price.is_none());
    assert!(null_bid.change.is_none());
    assert!(null_bid.change_percent.is_none());
    assert!(null_bid.volume.is_none());
    assert_eq!(
        null_ask
            .best_bid
            .as_ref()
            .map(ToString::to_string)
            .as_deref(),
        Some("21000.00")
    );
    assert!(null_ask.best_ask.is_none());
    assert_eq!(
        missing_ask
            .best_bid
            .as_ref()
            .map(ToString::to_string)
            .as_deref(),
        Some("21000.00")
    );
    assert!(missing_ask.best_ask.is_none());
    assert!(missing_ask.last_price.is_none());
    assert!(missing_ask.change.is_none());
    assert!(missing_ask.change_percent.is_none());
    assert!(missing_ask.open.is_none());
    assert!(missing_ask.high.is_none());
    assert!(missing_ask.low.is_none());
    assert!(missing_ask.volume.is_none());
}

#[test]
fn invocation_decodes_sparse_quote_without_event_timestamp() {
    let invocation = SignalRInvocation::from_json(
        r#"{
            "type": 1,
            "target": "GatewayQuote",
            "arguments": [
                "CON.F.US.MNQ.M26",
                {
                    "symbol": "F.US.MNQ",
                    "contract": "MNQM6",
                    "open": 21000.25,
                    "high": 21100.50,
                    "low": 20900.75,
                    "lastUpdated": "2026-01-01T00:00:04Z"
                }
            ]
        }"#,
    )
    .unwrap_or_else(|error| panic!("fixture JSON must decode: {error}"))
    .ok_or(RealtimeError::Protocol("missing invocation"))
    .unwrap_or_else(|error| panic!("fixture invocation must decode: {error}"));
    let quote: projectx_client::MarketQuote = invocation
        .decode()
        .unwrap_or_else(|error| panic!("sparse OHLC quote must decode: {error}"));

    assert!(quote.timestamp.is_none());
    assert_eq!(quote.last_updated.to_string(), "2026-01-01T00:00:04Z");
    assert_eq!(
        quote.open.as_ref().map(ToString::to_string).as_deref(),
        Some("21000.25")
    );
    assert_eq!(
        quote.high.as_ref().map(ToString::to_string).as_deref(),
        Some("21100.50")
    );
    assert_eq!(
        quote.low.as_ref().map(ToString::to_string).as_deref(),
        Some("20900.75")
    );
}

#[test]
fn invocation_batch_decodes_exact_entries_independently() {
    let invocation = SignalRInvocation::from_json(
        r#"{
            "type": 1,
            "target": "GatewayTrade",
            "arguments": [
                "CON.F.US.MNQ.M26",
                [
                    null,
                    {
                        "symbolId": "F.US.MNQ",
                        "price": 0.1000000000000000000000000001,
                        "timestamp": "2026-01-01T00:00:00Z",
                        "type": 0,
                        "volume": 1
                    },
                    {"symbolId": "malformed"}
                ]
            ]
        }"#,
    )
    .unwrap_or_else(|error| panic!("fixture JSON must decode: {error}"))
    .ok_or(RealtimeError::Protocol("missing invocation"))
    .unwrap_or_else(|error| panic!("fixture invocation must decode: {error}"));
    let decoded = invocation.decode_batch::<projectx_client::MarketTrade>();
    assert_eq!(decoded.len(), 2);
    assert_eq!(
        decoded[0]
            .as_ref()
            .unwrap_or_else(|error| panic!("first trade must decode: {error}"))
            .price
            .to_string(),
        "0.1000000000000000000000000001"
    );
    assert!(decoded[1].is_err());
}

#[tokio::test]
async fn concurrent_connect_installs_exactly_one_session() {
    let http = MockServer::start_async().await;
    let _login = http
        .mock_async(|when, then| {
            when.method(POST).path("/api/Auth/loginKey");
            then.status(200)
                .json_body(json!({"success": true, "errorCode": 0, "token": "synthetic-token"}));
        })
        .await;
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|error| panic!("fixture listener must bind: {error}"));
    let address = listener
        .local_addr()
        .unwrap_or_else(|error| panic!("fixture listener must have an address: {error}"));
    let server = tokio::spawn(async move {
        let (mut socket, _) = accept_socket(&listener).await;
        complete_handshake(&mut socket).await;
        wait_for_client_close(&mut socket).await
    });

    let client = fixture_client(&http, address);
    authenticate_fixture(&client).await;
    let realtime = client.realtime(Hub::Market);
    let (first, second) = tokio::join!(realtime.connect(), realtime.connect());
    assert!(
        matches!(
            (&first, &second),
            (Ok(()), Err(RealtimeError::AlreadyConnected))
        ) || matches!(
            (&first, &second),
            (Err(RealtimeError::AlreadyConnected), Ok(()))
        )
    );
    assert!(realtime.is_connected());
    realtime
        .disconnect()
        .await
        .unwrap_or_else(|error| panic!("fixture websocket must disconnect: {error}"));
    assert!(
        server
            .await
            .unwrap_or_else(|error| panic!("fixture server must join: {error}"))
    );
}

#[tokio::test]
async fn disconnect_during_handshake_fences_connected_publication() {
    let http = MockServer::start_async().await;
    let _login = http
        .mock_async(|when, then| {
            when.method(POST).path("/api/Auth/loginKey");
            then.status(200)
                .json_body(json!({"success": true, "errorCode": 0, "token": "synthetic-token"}));
        })
        .await;
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|error| panic!("fixture listener must bind: {error}"));
    let address = listener
        .local_addr()
        .unwrap_or_else(|error| panic!("fixture listener must have an address: {error}"));
    let (handshake_tx, handshake_rx) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut socket, _) = accept_socket(&listener).await;
        let Some(Ok(Message::Text(_))) = socket.next().await else {
            panic!("fixture must receive a handshake");
        };
        handshake_tx
            .send(())
            .unwrap_or_else(|()| panic!("handshake signal must send"));
        while socket.next().await.is_some() {}
    });

    let client = fixture_client(&http, address);
    authenticate_fixture(&client).await;
    let realtime = client.realtime(Hub::Market);
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("event receiver must be available"));
    let connecting = realtime.clone();
    let connect_task = tokio::spawn(async move { connecting.connect().await });
    handshake_rx
        .await
        .unwrap_or_else(|error| panic!("handshake signal must arrive: {error}"));
    realtime
        .disconnect()
        .await
        .unwrap_or_else(|error| panic!("connecting session must cancel cleanly: {error}"));
    assert!(matches!(
        connect_task
            .await
            .unwrap_or_else(|error| panic!("connect task must join: {error}")),
        Err(RealtimeError::ConnectionCancelled)
    ));
    assert!(!realtime.is_connected());
    assert!(
        tokio::time::timeout(Duration::from_millis(50), events.recv())
            .await
            .is_err()
    );
    server
        .await
        .unwrap_or_else(|error| panic!("fixture server must join: {error}"));
}

#[tokio::test]
async fn close_timeout_always_clears_the_session() {
    let http = MockServer::start_async().await;
    let _login = http
        .mock_async(|when, then| {
            when.method(POST).path("/api/Auth/loginKey");
            then.status(200)
                .json_body(json!({"success": true, "errorCode": 0, "token": "synthetic-token"}));
        })
        .await;
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|error| panic!("fixture listener must bind: {error}"));
    let address = listener
        .local_addr()
        .unwrap_or_else(|error| panic!("fixture listener must have an address: {error}"));
    let server = tokio::spawn(async move {
        let (mut socket, _) = accept_socket(&listener).await;
        complete_handshake(&mut socket).await;
        std::future::pending::<()>().await;
    });

    let client = fixture_client(&http, address);
    authenticate_fixture(&client).await;
    let realtime = client.realtime(Hub::Market);
    realtime
        .connect()
        .await
        .unwrap_or_else(|error| panic!("fixture websocket must connect: {error}"));
    tokio::time::pause();
    assert!(matches!(
        realtime.disconnect().await,
        Err(RealtimeError::Close)
    ));
    assert!(!realtime.is_connected());
    assert!(matches!(
        realtime.invoke("AfterClose", &[]).await,
        Err(RealtimeError::NotConnected)
    ));
    server.abort();
}

#[tokio::test]
async fn websocket_upgrade_has_a_bounded_timeout() {
    let http = MockServer::start_async().await;
    let _login = http
        .mock_async(|when, then| {
            when.method(POST).path("/api/Auth/loginKey");
            then.status(200)
                .json_body(json!({"success": true, "errorCode": 0, "token": "synthetic-token"}));
        })
        .await;
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|error| panic!("fixture listener must bind: {error}"));
    let address = listener
        .local_addr()
        .unwrap_or_else(|error| panic!("fixture listener must have an address: {error}"));
    let server = tokio::spawn(async move {
        let (_stream, _) = listener
            .accept()
            .await
            .unwrap_or_else(|error| panic!("fixture socket must accept: {error}"));
        std::future::pending::<()>().await;
    });

    let client = fixture_client(&http, address);
    authenticate_fixture(&client).await;
    let realtime = client.realtime(Hub::Market);
    tokio::time::pause();
    assert!(matches!(
        realtime.connect().await,
        Err(RealtimeError::ConnectionTimedOut)
    ));
    assert!(!realtime.is_connected());
    server.abort();
}

#[tokio::test]
async fn cancelled_admitted_invocation_preserves_the_generation() {
    let http = MockServer::start_async().await;
    let _login = http
        .mock_async(|when, then| {
            when.method(POST).path("/api/Auth/loginKey");
            then.status(200)
                .json_body(json!({"success": true, "errorCode": 0, "token": "synthetic-token"}));
        })
        .await;
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|error| panic!("fixture listener must bind: {error}"));
    let address = listener
        .local_addr()
        .unwrap_or_else(|error| panic!("fixture listener must have an address: {error}"));
    let (seen_tx, seen_rx) = oneshot::channel();
    let server = spawn_uncompleted_invocation_server(listener, seen_tx);

    let client = fixture_client(&http, address);
    authenticate_fixture(&client).await;
    let realtime = client.realtime(Hub::Market);
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("event receiver must be available"));
    realtime
        .connect()
        .await
        .unwrap_or_else(|error| panic!("fixture websocket must connect: {error}"));
    assert_eq!(events.recv().await, Some(RealtimeEvent::Connected));
    let invoking = realtime.clone();
    let task = tokio::spawn(async move { invoking.invoke("Cancelled", &[]).await });
    seen_rx
        .await
        .unwrap_or_else(|error| panic!("invocation signal must arrive: {error}"));
    task.abort();
    assert!(task.await.is_err());
    assert!(
        realtime.is_connected(),
        "cancelling one invocation must preserve its socket"
    );
    assert!(realtime.invoke("Healthy", &[]).await.is_ok());
    realtime
        .disconnect()
        .await
        .unwrap_or_else(|error| panic!("ended generation cleanup must be idempotent: {error}"));
    server
        .await
        .unwrap_or_else(|error| panic!("fixture server must join: {error}"));
}

#[tokio::test]
async fn invocation_timeout_preserves_the_ambiguous_generation() {
    exercise_invocation_deadline(None).await;
}

#[tokio::test]
async fn configured_invocation_deadline_preserves_the_socket() {
    exercise_invocation_deadline(Some(Duration::from_secs(2))).await;
}

async fn exercise_invocation_deadline(deadline: Option<Duration>) {
    let http = MockServer::start_async().await;
    let _login = http
        .mock_async(|when, then| {
            when.method(POST).path("/api/Auth/loginKey");
            then.status(200)
                .json_body(json!({"success": true, "errorCode": 0, "token": "synthetic-token"}));
        })
        .await;
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|error| panic!("fixture listener must bind: {error}"));
    let address = listener
        .local_addr()
        .unwrap_or_else(|error| panic!("fixture listener must have an address: {error}"));
    let (seen_tx, seen_rx) = oneshot::channel();
    let server = spawn_uncompleted_invocation_server(listener, seen_tx);

    let mut builder = fixture_builder(&http, address);
    if let Some(deadline) = deadline {
        builder = builder.realtime_invocation_timeout(deadline);
    }
    let client = builder.build().unwrap_or_else(|e| panic!("client: {e}"));
    authenticate_fixture(&client).await;
    let realtime = client.realtime(Hub::Market);
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("event receiver must be available"));
    realtime
        .connect()
        .await
        .unwrap_or_else(|error| panic!("fixture websocket must connect: {error}"));
    assert_eq!(events.recv().await, Some(RealtimeEvent::Connected));
    let invoking = realtime.clone();
    let task = tokio::spawn(async move { invoking.invoke("NoCompletion", &[]).await });
    seen_rx
        .await
        .unwrap_or_else(|error| panic!("invocation signal must arrive: {error}"));

    tokio::time::pause();
    tokio::time::advance(deadline.unwrap_or(Duration::from_secs(15)) + Duration::from_secs(1))
        .await;
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    assert!(task.is_finished(), "configured deadline was not honored");
    assert!(matches!(
        task.await
            .unwrap_or_else(|error| panic!("invocation task must join: {error}")),
        Err(RealtimeError::InvocationTimedOut { .. })
    ));
    assert!(
        realtime.is_connected(),
        "one completion deadline must preserve its socket"
    );
    tokio::time::resume();
    assert!(realtime.invoke("Healthy", &[]).await.is_ok());
    realtime
        .disconnect()
        .await
        .unwrap_or_else(|error| panic!("timed-out generation cleanup must be idempotent: {error}"));
    assert_eq!(events.recv().await, Some(RealtimeEvent::Disconnected));
    assert!(!realtime.is_connected());
    server
        .await
        .unwrap_or_else(|error| panic!("fixture server must join: {error}"));
}

#[tokio::test]
async fn dropping_last_client_handle_closes_the_transport() {
    let http = MockServer::start_async().await;
    let _login = http
        .mock_async(|when, then| {
            when.method(POST).path("/api/Auth/loginKey");
            then.status(200)
                .json_body(json!({"success": true, "errorCode": 0, "token": "synthetic-token"}));
        })
        .await;
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|error| panic!("fixture listener must bind: {error}"));
    let address = listener
        .local_addr()
        .unwrap_or_else(|error| panic!("fixture listener must have an address: {error}"));
    let server = tokio::spawn(async move {
        let (mut socket, _) = accept_socket(&listener).await;
        complete_handshake(&mut socket).await;
        while let Some(message) = socket.next().await {
            if matches!(message, Ok(Message::Close(_)) | Err(_)) {
                break;
            }
        }
    });

    let client = fixture_client(&http, address);
    authenticate_fixture(&client).await;
    let realtime = client.realtime(Hub::Market);
    realtime
        .connect()
        .await
        .unwrap_or_else(|error| panic!("fixture websocket must connect: {error}"));
    drop(realtime);
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), server).await,
        Ok(Ok(()))
    ));
}

#[tokio::test]
async fn reader_failure_orders_the_valid_suffix_before_the_terminal_boundary() {
    let http = MockServer::start_async().await;
    let _login = http
        .mock_async(|when, then| {
            when.method(POST).path("/api/Auth/loginKey");
            then.status(200)
                .json_body(json!({"success": true, "errorCode": 0, "token": "synthetic-token"}));
        })
        .await;
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|error| panic!("fixture listener must bind: {error}"));
    let address = listener
        .local_addr()
        .unwrap_or_else(|error| panic!("fixture listener must have an address: {error}"));
    let server = tokio::spawn(async move {
        let (mut socket, _) = accept_socket(&listener).await;
        complete_handshake(&mut socket).await;
        socket
            .send(Message::Text(
                format!(
                    "{}{TERMINATOR}{{broken}}{TERMINATOR}{}{TERMINATOR}",
                    json!({"type":42,"sequence":"before"}),
                    json!({"type":42,"sequence":"after"}),
                )
                .into(),
            ))
            .await
            .unwrap_or_else(|error| panic!("fixture records must send: {error}"));
    });

    let client = fixture_client(&http, address);
    authenticate_fixture(&client).await;
    let realtime = client.realtime(Hub::User);
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("event receiver must be available"));
    realtime
        .connect()
        .await
        .unwrap_or_else(|error| panic!("fixture websocket must connect: {error}"));
    assert!(matches!(
        events.recv().await,
        Some(RealtimeEvent::Connected)
    ));
    server
        .await
        .unwrap_or_else(|error| panic!("fixture server must join: {error}"));
    for expected in [
        RealtimeEvent::Message(json!({"type":42,"sequence":"before"})),
        RealtimeEvent::TransportGap,
        RealtimeEvent::Message(json!({"type":42,"sequence":"after"})),
        RealtimeEvent::Disconnected,
    ] {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), events.recv()).await,
            Ok(Some(expected))
        );
    }
    assert!(!realtime.is_connected());
    assert!(matches!(
        realtime.invoke("AfterReaderFailure", &[]).await,
        Err(RealtimeError::NotConnected)
    ));
    realtime
        .disconnect()
        .await
        .unwrap_or_else(|error| panic!("disconnected session cleanup must be idempotent: {error}"));
}

#[tokio::test]
async fn signalr_keepalive_is_internal_and_close_ends_the_generation() {
    let http = MockServer::start_async().await;
    let _login = http
        .mock_async(|when, then| {
            when.method(POST).path("/api/Auth/loginKey");
            then.status(200)
                .json_body(json!({"success": true, "errorCode": 0, "token": "synthetic-token"}));
        })
        .await;
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|error| panic!("fixture listener must bind: {error}"));
    let address = listener
        .local_addr()
        .unwrap_or_else(|error| panic!("fixture listener must have an address: {error}"));
    let server = tokio::spawn(async move {
        let (mut socket, _) = accept_socket(&listener).await;
        complete_handshake(&mut socket).await;
        socket
            .send(Message::Text(
                format!(
                    "{}{}{}{}",
                    json!({"type": 6}),
                    TERMINATOR,
                    json!({"type": 7}),
                    TERMINATOR
                )
                .into(),
            ))
            .await
            .unwrap_or_else(|error| panic!("control frames must send: {error}"));
    });

    let client = fixture_client(&http, address);
    authenticate_fixture(&client).await;
    let realtime = client.realtime(Hub::Market);
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("event receiver must be available"));
    realtime
        .connect()
        .await
        .unwrap_or_else(|error| panic!("fixture websocket must connect: {error}"));
    assert!(matches!(
        events.recv().await,
        Some(RealtimeEvent::Connected)
    ));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), events.recv()).await,
        Ok(Some(RealtimeEvent::Disconnected))
    ));
    assert!(!realtime.is_connected());
    server
        .await
        .unwrap_or_else(|error| panic!("fixture server must join: {error}"));
}

#[tokio::test]
async fn idle_session_sends_client_signalr_keepalive() {
    let http = MockServer::start_async().await;
    let _login = http
        .mock_async(|when, then| {
            when.method(POST).path("/api/Auth/loginKey");
            then.status(200)
                .json_body(json!({"success": true, "errorCode": 0, "token": "synthetic-token"}));
        })
        .await;
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|error| panic!("fixture listener must bind: {error}"));
    let address = listener
        .local_addr()
        .unwrap_or_else(|error| panic!("fixture listener must have an address: {error}"));
    let (keepalive_tx, mut keepalive_rx) = mpsc::channel(1);
    let server = tokio::spawn(async move {
        let (mut socket, _) = accept_socket(&listener).await;
        complete_handshake(&mut socket).await;
        while let Some(message) = socket.next().await {
            match message {
                Ok(Message::Text(frame)) => {
                    let payload: Value = serde_json::from_str(frame.trim_end_matches(TERMINATOR))
                        .unwrap_or_else(|error| panic!("control frame must be JSON: {error}"));
                    if payload.get("type").and_then(Value::as_u64) == Some(6) {
                        keepalive_tx
                            .send(())
                            .await
                            .unwrap_or_else(|error| panic!("keepalive signal must send: {error}"));
                    }
                }
                Ok(Message::Close(_)) => {
                    socket
                        .flush()
                        .await
                        .unwrap_or_else(|error| panic!("close response must flush: {error}"));
                    break;
                }
                Ok(_) => {}
                Err(_) => break,
            }
        }
    });

    let client = fixture_client(&http, address);
    authenticate_fixture(&client).await;
    let realtime = client.realtime(Hub::Market);
    realtime
        .connect()
        .await
        .unwrap_or_else(|error| panic!("fixture websocket must connect: {error}"));
    tokio::time::pause();
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    let mut keepalive_seen = false;
    for _ in 0..20 {
        tokio::time::advance(Duration::from_secs(1)).await;
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        if keepalive_rx.try_recv().is_ok() {
            keepalive_seen = true;
            break;
        }
    }
    assert!(keepalive_seen, "idle client must send a SignalR ping");
    tokio::time::resume();
    realtime
        .disconnect()
        .await
        .unwrap_or_else(|error| panic!("fixture websocket must disconnect: {error}"));
    server
        .await
        .unwrap_or_else(|error| panic!("fixture server must join: {error}"));
}

// Fixture server for the paused-time liveness test. It answers the client's
// socket probes explicitly — the implicit tungstenite pong flush lands on the
// server's next socket poll — and follows each echo with an application
// invocation. The client's reader processes frames in order, so consuming that
// invocation proves the reader already acknowledged the probe echo.
fn spawn_ping_pong_server(
    listener: TcpListener,
) -> (
    mpsc::Sender<()>,
    mpsc::Receiver<()>,
    tokio::task::JoinHandle<()>,
) {
    let (ping_tx, mut ping_rx) = mpsc::channel(1);
    let (pong_tx, pong_rx) = mpsc::channel(1);
    let server = tokio::spawn(async move {
        let (mut socket, _) = accept_socket(&listener).await;
        complete_handshake(&mut socket).await;
        loop {
            tokio::select! {
                command = ping_rx.recv() => {
                    if command.is_none() {
                        break;
                    }
                    socket
                        .send(Message::Ping(Vec::new().into()))
                        .await
                        .unwrap_or_else(|error| panic!("ping must send: {error}"));
                }
                message = socket.next() => match message {
                    Some(Ok(Message::Ping(payload))) => {
                        socket
                            .send(Message::Pong(payload))
                            .await
                            .unwrap_or_else(|error| panic!("probe echo must send: {error}"));
                        socket
                            .send(Message::Text(
                                format!(
                                    "{}{TERMINATOR}",
                                    json!({"type":1,"target":"probe-witness","arguments":["probe"]})
                                )
                                .into(),
                            ))
                            .await
                            .unwrap_or_else(|error| panic!("witness must send: {error}"));
                    }
                    Some(Ok(Message::Pong(_))) => {
                        match pong_tx.try_send(()) {
                            Ok(()) | Err(mpsc::error::TrySendError::Full(())) => {}
                            Err(mpsc::error::TrySendError::Closed(())) => break,
                        }
                    }
                    Some(Ok(Message::Close(_))) => {
                        socket
                            .flush()
                            .await
                            .unwrap_or_else(|error| panic!("close response must flush: {error}"));
                        break;
                    }
                    None | Some(Err(_)) => break,
                    Some(Ok(_)) => {}
                }
            }
        }
    });
    (ping_tx, pong_rx, server)
}

#[tokio::test]
async fn ping_and_pong_traffic_keeps_the_session_live() {
    let http = MockServer::start_async().await;
    let _login = http
        .mock_async(|when, then| {
            when.method(POST).path("/api/Auth/loginKey");
            then.status(200)
                .json_body(json!({"success": true, "errorCode": 0, "token": "synthetic-token"}));
        })
        .await;
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|error| panic!("fixture listener must bind: {error}"));
    let address = listener
        .local_addr()
        .unwrap_or_else(|error| panic!("fixture listener must have an address: {error}"));
    let (ping_tx, mut pong_rx, server) = spawn_ping_pong_server(listener);

    let client = fixture_client(&http, address);
    authenticate_fixture(&client).await;
    let realtime = client.realtime(Hub::Market);
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("event receiver must be available"));
    realtime
        .connect()
        .await
        .unwrap_or_else(|error| panic!("fixture websocket must connect: {error}"));
    assert!(matches!(
        events.recv().await,
        Some(RealtimeEvent::Connected)
    ));
    tokio::time::pause();
    // Run the socket tasks past their start handshakes while time is frozen so
    // the writer's probe and keepalive timers are created on the paused grid.
    // First polled any later, the writer's first deadline would land a full
    // interval ahead of the advances and strand the pump on a fifteen-second
    // real park with no socket traffic to wake it.
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    // One advance per probe interval. The advance overshoots the boundary by
    // 100ms so the writer's due boundary timer fires while the clock is still
    // frozen, and this window's probe is on the wire before any park can
    // outlast its deadline. The round trips that prove the window ran — the
    // session ping/pong exchange and an application invocation sent after the
    // probe echo — run with the clock resumed: tokio's paused driver jumps the
    // clock to the next pending timer deadline whenever every task parks
    // awaiting real loopback I/O, so holding a live probe deadline across
    // those parks let the deadline fire before its pong arrived and tore the
    // generation down. Resumed, the next deadline is 15 real seconds away,
    // only real time can reach it, and the pump's own traffic always wakes the
    // parks first. The witness still closes each window: the client's reader
    // processes frames in order, so consuming an invocation that follows the
    // probe echo proves the echo was acknowledged before the next mock
    // advance.
    for _ in 0..4 {
        tokio::time::advance(Duration::from_millis(15_100)).await;
        tokio::time::resume();
        ping_tx
            .send(())
            .await
            .unwrap_or_else(|error| panic!("ping command must send: {error}"));
        pong_rx
            .recv()
            .await
            .unwrap_or_else(|| panic!("pong must arrive"));
        let witnessed = events
            .recv()
            .await
            .unwrap_or_else(|| panic!("event stream must stay open"));
        assert!(
            matches!(&witnessed, RealtimeEvent::Invocation(invocation)
                if invocation.target() == "probe-witness"),
            "expected the probe witness invocation: {witnessed:?}"
        );
        tokio::time::pause();
    }
    assert!(realtime.is_connected());
    assert!(!server.is_finished());
    tokio::time::resume();
    drop(realtime);
    drop(ping_tx);
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), server).await,
        Ok(Ok(()))
    ));
}

// Deterministic reproduction of the intermittent failure in issue #53: a peer
// that never answers the socket probe is torn down when the next probe tick
// observes the unanswered probe. The old fixture relied on an implicit
// wall-clock pong echo racing the mock clock, which let this teardown fire
// spuriously under parallel load. Holding the socket open without reading
// suppresses the protocol-level pong reply, so the probe stays unanswered.
#[tokio::test]
async fn unanswered_socket_probe_ends_the_generation() {
    let http = MockServer::start_async().await;
    let _login = http
        .mock_async(|when, then| {
            when.method(POST).path("/api/Auth/loginKey");
            then.status(200)
                .json_body(json!({"success": true, "errorCode": 0, "token": "synthetic-token"}));
        })
        .await;
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|error| panic!("fixture listener must bind: {error}"));
    let address = listener
        .local_addr()
        .unwrap_or_else(|error| panic!("fixture listener must have an address: {error}"));
    let (ready, ready_rx) = oneshot::channel();
    let (release, release_rx) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut socket, _) = accept_socket(&listener).await;
        complete_handshake(&mut socket).await;
        let _ = ready.send(());
        // Hold TCP open without reading: an active WebSocket probe gets no pong.
        let _ = release_rx.await;
        drop(socket);
        // The probe teardown must not invent a reconnect attempt of its own.
        assert!(
            tokio::time::timeout(Duration::from_millis(100), listener.accept())
                .await
                .is_err()
        );
    });

    let client = fixture_client(&http, address);
    authenticate_fixture(&client).await;
    let realtime = client.realtime(Hub::Market);
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("event receiver must be available"));
    realtime
        .connect()
        .await
        .unwrap_or_else(|error| panic!("fixture websocket must connect: {error}"));
    assert!(matches!(
        events.recv().await,
        Some(RealtimeEvent::Connected)
    ));
    ready_rx
        .await
        .unwrap_or_else(|error| panic!("fixture ready must signal: {error}"));
    tokio::time::pause();
    // Run the socket tasks past their start handshakes while time is frozen so
    // the writer's probe timers are created on the paused grid before any
    // advance; polled any later, their first deadline would land a full
    // interval ahead of the frozen instant and pin nothing.
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    // Step to the probe boundary in bounded settled advances: the first due
    // probe tick sends the probe, and the next tick observing it still
    // unanswered — not ordinary silence — ends the generation. The peer
    // answers nothing, so reaching that boundary needs no wall-clock
    // scheduling.
    for _ in 0..60 {
        tokio::time::advance(Duration::from_secs(1)).await;
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        if !realtime.is_connected() {
            break;
        }
    }
    // The active probe deadline, rather than ordinary silence, ends this socket.
    assert!(matches!(
        events.recv().await,
        Some(RealtimeEvent::Disconnected)
    ));
    assert!(!realtime.is_connected());
    assert!(realtime.disconnect().await.is_ok());
    tokio::time::resume();
    let _ = release.send(());
    server
        .await
        .unwrap_or_else(|error| panic!("fixture server must join: {error}"));
}

async fn exercise_malformed_records_skipped(records: String, expected_records: usize) {
    let http = MockServer::start_async().await;
    let _login = http
        .mock_async(|when, then| {
            when.method(POST).path("/api/Auth/loginKey");
            then.status(200)
                .json_body(json!({"success":true,"errorCode":0,"token":"synthetic"}));
        })
        .await;
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|e| panic!("bind: {e}"));
    let address = listener
        .local_addr()
        .unwrap_or_else(|e| panic!("address: {e}"));
    let server = tokio::spawn(async move {
        let (mut socket, _) = accept_socket(&listener).await;
        complete_handshake(&mut socket).await;
        while let Some(Ok(message)) = socket.next().await {
            match message {
                Message::Text(text) => {
                    let value: Value = serde_json::from_str(text.trim_end_matches(TERMINATOR))
                        .unwrap_or_else(|e| panic!("request: {e}"));
                    let Some(id) = value.get("invocationId") else {
                        continue;
                    };
                    let completion = json!({"type":3,"invocationId":id});
                    let data = if value["target"] == "Trigger" {
                        records.clone()
                    } else {
                        format!("{}{TERMINATOR}", json!({"type":42,"after":true}))
                    };
                    socket
                        .send(Message::Text(
                            format!("{data}{completion}{TERMINATOR}").into(),
                        ))
                        .await
                        .unwrap_or_else(|e| panic!("response: {e}"));
                }
                Message::Close(_) => {
                    let _ = socket.flush().await;
                    break;
                }
                _ => {}
            }
        }
    });
    let client = fixture_builder(&http, address)
        .build()
        .unwrap_or_else(|e| panic!("client: {e}"));
    authenticate_fixture(&client).await;
    let realtime = client.realtime(Hub::Market);
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("receiver"));
    assert!(realtime.connect().await.is_ok());
    let first = events
        .recv_message()
        .await
        .unwrap_or_else(|| panic!("connected"));
    assert_eq!(first.event, RealtimeEvent::Connected);
    let session = realtime
        .session()
        .unwrap_or_else(|e| panic!("session: {e}"));
    assert_eq!(session.generation(), first.generation);
    assert!(session.invoke("Trigger", &[]).await.is_ok());
    let mut sequence = 0u64;
    for _ in 0..expected_records {
        let message = events
            .recv_message()
            .await
            .unwrap_or_else(|| panic!("record around a malformed record"));
        assert_eq!(message.generation, first.generation);
        let RealtimeEvent::Message(value) = message.event else {
            panic!("expected an application record, got {:?}", message.event);
        };
        if let Some(observed) = value.get("sequence").and_then(Value::as_u64) {
            assert_eq!(
                observed, sequence,
                "records must arrive in source order across a malformed record"
            );
            sequence += 1;
        }
    }
    // Later input remains available on the same connection.
    assert!(realtime.is_connected());
    assert!(session.invoke("Healthy", &[]).await.is_ok());
    let after = events
        .recv_message()
        .await
        .unwrap_or_else(|| panic!("continued data"));
    assert_eq!(after.generation, first.generation);
    assert_eq!(
        after.event,
        RealtimeEvent::Message(json!({"type":42,"after":true}))
    );
    assert!(realtime.disconnect().await.is_ok());
    assert_eq!(events.recv().await, Some(RealtimeEvent::Disconnected));
    server.await.unwrap_or_else(|e| panic!("server: {e}"));
}

#[tokio::test]
async fn malformed_record_is_skipped_and_later_records_still_arrive() {
    exercise_malformed_records_skipped(
        format!(
            "{}{TERMINATOR}{TERMINATOR}{{broken}}{TERMINATOR}{}{TERMINATOR}",
            json!({"type":42,"sequence":"before"}),
            json!({"type":42,"sequence":"after"}),
        ),
        2,
    )
    .await;
}

#[tokio::test]
async fn malformed_record_after_a_backlog_does_not_hide_later_records() {
    use std::fmt::Write as _;
    let mut records = String::new();
    for sequence in 0..513u64 {
        write!(
            records,
            "{}{TERMINATOR}",
            json!({"type":42,"sequence":sequence})
        )
        .unwrap_or_else(|e| panic!("fixture format: {e}"));
    }
    write!(
        records,
        "{{broken}}{TERMINATOR}{}{TERMINATOR}",
        json!({"type":42,"sequence":513})
    )
    .unwrap_or_else(|e| panic!("fixture format: {e}"));
    exercise_malformed_records_skipped(records, 514).await;
}

#[tokio::test]
async fn malformed_invocation_arguments_are_skipped_without_a_gap() {
    // The SharurMinus#1180 case: one type-1 record whose contract argument
    // fails validation must not cost a whole-source gap.
    exercise_malformed_records_skipped(
        format!(
            "{}{TERMINATOR}{}{TERMINATOR}{}{TERMINATOR}{}{TERMINATOR}",
            json!({"type":1,"target":"ContractChange","arguments":[5,{"price":1}]}),
            json!({"type":1,"target":"ContractChange","arguments":[]}),
            json!({"type":1,"target":"ContractChange","arguments":[{"a":1},{"b":2},{"c":3}]}),
            json!({"type":42,"sequence":"after"}),
        ),
        1,
    )
    .await;
}

#[tokio::test]
async fn unterminated_trailing_record_is_dropped_without_a_gap() {
    let http = MockServer::start_async().await;
    let _login = http
        .mock_async(|when, then| {
            when.method(POST).path("/api/Auth/loginKey");
            then.status(200)
                .json_body(json!({"success":true,"errorCode":0,"token":"synthetic"}));
        })
        .await;
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|e| panic!("bind: {e}"));
    let address = listener
        .local_addr()
        .unwrap_or_else(|e| panic!("address: {e}"));
    let server = tokio::spawn(async move {
        let (mut socket, _) = accept_socket(&listener).await;
        complete_handshake(&mut socket).await;
        let mut tail_pushed = false;
        while let Some(Ok(message)) = socket.next().await {
            match message {
                Message::Text(text) => {
                    let value: Value = serde_json::from_str(text.trim_end_matches(TERMINATOR))
                        .unwrap_or_else(|e| panic!("request: {e}"));
                    let Some(id) = value.get("invocationId") else {
                        continue;
                    };
                    let completion = json!({"type":3,"invocationId":id});
                    let data = if value["target"] == "Trigger" {
                        format!("{}{TERMINATOR}", json!({"type":42,"sequence":"before"}))
                    } else {
                        format!("{}{TERMINATOR}", json!({"type":42,"after":true}))
                    };
                    socket
                        .send(Message::Text(
                            format!("{data}{completion}{TERMINATOR}").into(),
                        ))
                        .await
                        .unwrap_or_else(|e| panic!("response: {e}"));
                    if value["target"] == "Trigger" && !tail_pushed {
                        tail_pushed = true;
                        // One provider record arrives without its terminator.
                        socket
                            .send(Message::Text("{\"type\":42,\"tail\":true}".into()))
                            .await
                            .unwrap_or_else(|e| panic!("tail: {e}"));
                    }
                }
                Message::Close(_) => {
                    let _ = socket.flush().await;
                    break;
                }
                _ => {}
            }
        }
    });
    let client = fixture_builder(&http, address)
        .build()
        .unwrap_or_else(|e| panic!("client: {e}"));
    authenticate_fixture(&client).await;
    let realtime = client.realtime(Hub::Market);
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("receiver"));
    assert!(realtime.connect().await.is_ok());
    let first = events
        .recv_message()
        .await
        .unwrap_or_else(|| panic!("connected"));
    assert_eq!(first.event, RealtimeEvent::Connected);
    let session = realtime
        .session()
        .unwrap_or_else(|e| panic!("session: {e}"));
    assert!(session.invoke("Trigger", &[]).await.is_ok());
    let before = events
        .recv_message()
        .await
        .unwrap_or_else(|| panic!("before"));
    assert_eq!(
        before.event,
        RealtimeEvent::Message(json!({"type":42,"sequence":"before"}))
    );
    // The unterminated tail was dropped: the next delivered record is the
    // Healthy response, not the tail and not a gap.
    assert!(session.invoke("Healthy", &[]).await.is_ok());
    let after = events
        .recv_message()
        .await
        .unwrap_or_else(|| panic!("continued data"));
    assert_eq!(
        after.event,
        RealtimeEvent::Message(json!({"type":42,"after":true}))
    );
    assert!(realtime.is_connected());
    assert!(realtime.disconnect().await.is_ok());
    assert_eq!(events.recv().await, Some(RealtimeEvent::Disconnected));
    server.await.unwrap_or_else(|e| panic!("server: {e}"));
}

#[tokio::test]
async fn undecodable_binary_frame_preserves_later_data_after_transport_gap() {
    // Invalid UTF-8 loses an unknown number of records on either hub.
    let http = MockServer::start_async().await;
    let _login = http
        .mock_async(|when, then| {
            when.method(POST).path("/api/Auth/loginKey");
            then.status(200)
                .json_body(json!({"success":true,"errorCode":0,"token":"synthetic"}));
        })
        .await;
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|e| panic!("bind: {e}"));
    let address = listener
        .local_addr()
        .unwrap_or_else(|e| panic!("address: {e}"));
    let server = tokio::spawn(async move {
        let (mut socket, _) = accept_socket(&listener).await;
        complete_handshake(&mut socket).await;
        while let Some(Ok(message)) = socket.next().await {
            match message {
                Message::Text(text) => {
                    let value: Value = serde_json::from_str(text.trim_end_matches(TERMINATOR))
                        .unwrap_or_else(|e| panic!("request: {e}"));
                    let Some(id) = value.get("invocationId") else {
                        continue;
                    };
                    let completion = json!({"type":3,"invocationId":id});
                    let data = if value["target"] == "Trigger" {
                        socket
                            .send(Message::Binary(vec![0xff, 0xfe].into()))
                            .await
                            .unwrap_or_else(|e| panic!("binary: {e}"));
                        String::new()
                    } else {
                        format!("{}{TERMINATOR}", json!({"type":42,"after":true}))
                    };
                    socket
                        .send(Message::Text(
                            format!("{data}{completion}{TERMINATOR}").into(),
                        ))
                        .await
                        .unwrap_or_else(|e| panic!("response: {e}"));
                }
                Message::Close(_) => {
                    let _ = socket.flush().await;
                    break;
                }
                _ => {}
            }
        }
    });
    let client = fixture_builder(&http, address)
        .build()
        .unwrap_or_else(|e| panic!("client: {e}"));
    authenticate_fixture(&client).await;
    let realtime = client.realtime(Hub::Market);
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("receiver"));
    assert!(realtime.connect().await.is_ok());
    let first = events
        .recv_message()
        .await
        .unwrap_or_else(|| panic!("connected"));
    assert_eq!(first.event, RealtimeEvent::Connected);
    let session = realtime
        .session()
        .unwrap_or_else(|e| panic!("session: {e}"));
    assert_eq!(session.generation(), first.generation);
    // Completion confirms that loss and later input arrived while held.
    assert!(session.invoke("Trigger", &[]).await.is_ok());
    assert!(session.invoke("Healthy", &[]).await.is_ok());
    assert_eq!(events.queued_event_count(), 2);
    let gap = events.recv_message().await.unwrap_or_else(|| panic!("gap"));
    assert_eq!(gap.generation, first.generation);
    assert_eq!(gap.event, RealtimeEvent::TransportGap);
    assert!(realtime.is_connected());
    let after = events
        .recv_message()
        .await
        .unwrap_or_else(|| panic!("continued data"));
    assert_eq!(after.generation, first.generation);
    assert_eq!(
        after.event,
        RealtimeEvent::Message(json!({"type":42,"after":true}))
    );
    assert!(realtime.disconnect().await.is_ok());
    assert_eq!(events.recv().await, Some(RealtimeEvent::Disconnected));
    server.await.unwrap_or_else(|e| panic!("server: {e}"));
}

#[tokio::test]
async fn quiet_socket_survives_inactivity_watchdog_interval() {
    let http = MockServer::start_async().await;
    let _login = http
        .mock_async(|when, then| {
            when.method(POST).path("/api/Auth/loginKey");
            then.status(200)
                .json_body(json!({"success":true,"errorCode":0,"token":"synthetic"}));
        })
        .await;
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|e| panic!("bind: {e}"));
    let address = listener
        .local_addr()
        .unwrap_or_else(|e| panic!("address: {e}"));
    let (seen, _seen) = oneshot::channel();
    let server = spawn_uncompleted_invocation_server(listener, seen);
    let client = fixture_client(&http, address);
    authenticate_fixture(&client).await;
    let realtime = client.realtime(Hub::Market);
    assert!(realtime.connect().await.is_ok());
    let generation = realtime
        .session()
        .unwrap_or_else(|e| panic!("session: {e}"))
        .generation();
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(90)).await;
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    tokio::time::resume();
    assert_eq!(
        realtime
            .session()
            .unwrap_or_else(|e| panic!("quiet session: {e}"))
            .generation(),
        generation
    );
    assert!(realtime.invoke("Healthy", &[]).await.is_ok());
    assert!(realtime.disconnect().await.is_ok());
    server.await.unwrap_or_else(|e| panic!("server: {e}"));
}

#[tokio::test]
async fn failed_active_ping_ends_socket_and_explicit_disconnect_cancels_retry() {
    let http = MockServer::start_async().await;
    let _login = http
        .mock_async(|when, then| {
            when.method(POST).path("/api/Auth/loginKey");
            then.status(200)
                .json_body(json!({"success":true,"errorCode":0,"token":"synthetic"}));
        })
        .await;
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|e| panic!("bind: {e}"));
    let address = listener
        .local_addr()
        .unwrap_or_else(|e| panic!("address: {e}"));
    let (ready, ready_rx) = oneshot::channel();
    let (release, release_rx) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut socket, _) = accept_socket(&listener).await;
        complete_handshake(&mut socket).await;
        let _ = ready.send(());
        // Hold TCP open without reading: an active WebSocket probe gets no pong.
        let _ = release_rx.await;
        drop(socket);
        // User Disconnect must have cancelled recovery, so there is no new socket.
        assert!(
            tokio::time::timeout(Duration::from_millis(100), listener.accept())
                .await
                .is_err()
        );
    });
    let client = fixture_client(&http, address);
    authenticate_fixture(&client).await;
    let realtime = client.realtime(Hub::Market);
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("receiver"));
    assert!(realtime.connect().await.is_ok());
    assert_eq!(events.recv().await, Some(RealtimeEvent::Connected));
    ready_rx.await.unwrap_or_else(|e| panic!("ready: {e}"));
    tokio::time::pause();
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    for _ in 0..60 {
        tokio::time::advance(Duration::from_secs(1)).await;
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        if !realtime.is_connected() {
            break;
        }
    }
    // The active probe deadline, rather than ordinary silence, ends this socket.
    assert!(!realtime.is_connected());
    assert!(realtime.disconnect().await.is_ok());
    tokio::time::advance(Duration::from_mins(1)).await;
    tokio::time::resume();
    let _ = release.send(());
    server.await.unwrap_or_else(|e| panic!("server: {e}"));
}

#[tokio::test]
async fn failed_probe_reconnects_with_a_fresh_generation() {
    let http = MockServer::start_async().await;
    let _login = http
        .mock_async(|when, then| {
            when.method(POST).path("/api/Auth/loginKey");
            then.status(200)
                .json_body(json!({"success":true,"errorCode":0,"token":"synthetic"}));
        })
        .await;
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|e| panic!("bind: {e}"));
    let address = listener
        .local_addr()
        .unwrap_or_else(|e| panic!("address: {e}"));
    let (release, release_rx) = oneshot::channel();
    // The first socket stops reading after handshake, leaving the active probe unanswered.
    let server = spawn_reconnect_server(listener, release_rx);
    let client = fixture_client(&http, address);
    authenticate_fixture(&client).await;
    let realtime = client.realtime(Hub::Market);
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("receiver"));
    assert!(realtime.connect().await.is_ok());
    let old = realtime
        .session()
        .unwrap_or_else(|e| panic!("session: {e}"));
    assert_eq!(events.recv().await, Some(RealtimeEvent::Connected));
    tokio::time::pause();
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    for _ in 0..60 {
        tokio::time::advance(Duration::from_secs(1)).await;
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        if !realtime.is_connected() {
            break;
        }
    }
    assert!(!realtime.is_connected());
    tokio::time::resume();
    let ended = events
        .recv_message()
        .await
        .unwrap_or_else(|| panic!("ended"));
    assert_eq!(ended.generation, old.generation());
    assert_eq!(ended.event, RealtimeEvent::Disconnected);
    let _ = release.send(());
    let replacement = tokio::time::timeout(Duration::from_secs(8), events.recv_message())
        .await
        .unwrap_or_else(|e| panic!("reconnect deadline: {e}"))
        .unwrap_or_else(|| panic!("replacement"));
    assert_eq!(replacement.event, RealtimeEvent::Reconnected);
    assert_ne!(replacement.generation, old.generation());
    assert!(matches!(
        old.invoke("Stale", &[]).await,
        Err(RealtimeError::StaleGeneration)
    ));
    assert!(realtime.invoke("Healthy", &[]).await.is_ok());
    assert!(realtime.disconnect().await.is_ok());
    server.await.unwrap_or_else(|e| panic!("server: {e}"));
}

async fn load_fixture() -> (MockServer, Client, TcpListener) {
    let http = MockServer::start_async().await;
    http.mock_async(|when, then| {
        when.method(POST).path("/api/Auth/loginKey");
        then.status(200)
            .json_body(json!({"success":true,"errorCode":0,"token":"synthetic"}));
    })
    .await;
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|e| panic!("bind: {e}"));
    let address = listener
        .local_addr()
        .unwrap_or_else(|e| panic!("address: {e}"));
    let client = fixture_client(&http, address);
    authenticate_fixture(&client).await;
    (http, client, listener)
}

#[tokio::test]
async fn default_transport_preserves_twenty_thousand_event_burst_on_one_socket() {
    exercise_large_burst(false).await;
}

#[tokio::test]
async fn running_consumer_drains_a_large_single_frame() {
    exercise_large_burst(true).await;
}

async fn exercise_large_burst(consume_immediately: bool) {
    use std::fmt::Write as _;
    let (_http, client, listener) = load_fixture().await;
    let server = tokio::spawn(async move {
        let (mut socket, _) = accept_socket(&listener).await;
        complete_handshake(&mut socket).await;
        let Some(Ok(Message::Text(request))) = socket.next().await else {
            panic!("request");
        };
        let request: Value = serde_json::from_str(request.trim_end_matches(TERMINATOR))
            .unwrap_or_else(|e| panic!("request JSON: {e}"));
        let mut records = String::new();
        for sequence in 0..20_000 {
            write!(
                records,
                "{}{TERMINATOR}",
                json!({"type":42,"sequence":sequence,"payload":"x".repeat(256)})
            )
            .unwrap_or_else(|e| panic!("format: {e}"));
        }
        write!(
            records,
            "{}{TERMINATOR}",
            json!({"type":3,"invocationId":request["invocationId"]})
        )
        .unwrap_or_else(|e| panic!("format: {e}"));
        socket
            .send(Message::Text(records.into()))
            .await
            .unwrap_or_else(|e| panic!("send: {e}"));
        assert!(wait_for_client_close(&mut socket).await);
    });
    let realtime = client.realtime(Hub::Market);
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("receiver"));
    assert!(realtime.connect().await.is_ok());
    let first = events
        .recv_message()
        .await
        .unwrap_or_else(|| panic!("connected"));
    let handle = realtime
        .session()
        .unwrap_or_else(|e| panic!("session: {e}"));
    let mut completion = tokio::spawn(async move { handle.invoke("Burst", &[]).await });
    if !consume_immediately {
        // Deliberately pause the consumer until all records and completion arrived.
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(5), &mut completion).await,
            Ok(Ok(Ok(())))
        ));
    }
    for sequence in 0..20_000 {
        let event = events
            .recv_message()
            .await
            .unwrap_or_else(|| panic!("event {sequence}"));
        assert_eq!(event.generation, first.generation);
        let RealtimeEvent::Message(value) = event.event else {
            panic!("burst lost continuity at {sequence}");
        };
        assert_eq!(value["sequence"], sequence);
    }
    if consume_immediately {
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(5), completion).await,
            Ok(Ok(Ok(())))
        ));
    }
    assert!(realtime.is_connected());
    assert!(realtime.disconnect().await.is_ok());
    server.await.unwrap_or_else(|e| panic!("server: {e}"));
}

#[tokio::test]
async fn default_transport_accepts_a_thousand_concurrent_subscriptions() {
    exercise_concurrent_subscriptions(1_024, false).await;
}

#[tokio::test]
async fn configured_capacity_accepts_five_thousand_concurrent_subscriptions() {
    exercise_concurrent_subscriptions(5_000, true).await;
}

async fn exercise_concurrent_subscriptions(count: usize, configure: bool) {
    use std::collections::BTreeSet;
    let (http, mut client, listener) = load_fixture().await;
    if configure {
        client = fixture_builder(
            &http,
            listener
                .local_addr()
                .unwrap_or_else(|e| panic!("address: {e}")),
        )
        .realtime_writer_capacity(8_192)
        .realtime_pending_invocation_capacity(8_192)
        .build()
        .unwrap_or_else(|e| panic!("client: {e}"));
        authenticate_fixture(&client).await;
        client = client.clone(); // Hub configuration follows REST-client clones.
    }
    let server = tokio::spawn(async move {
        let (mut socket, _) = accept_socket(&listener).await;
        complete_handshake(&mut socket).await;
        let mut ids = BTreeSet::new();
        // No completion until all requests are admitted: exercise actual concurrency.
        for _ in 0..count {
            let Some(Ok(Message::Text(request))) = socket.next().await else {
                panic!("subscription");
            };
            let request: Value = serde_json::from_str(request.trim_end_matches(TERMINATOR))
                .unwrap_or_else(|e| panic!("request JSON: {e}"));
            assert_eq!(request["target"], "SubscribeContractQuotes");
            assert!(
                ids.insert(
                    request["invocationId"]
                        .as_str()
                        .unwrap_or_else(|| panic!("identity"))
                        .to_owned()
                )
            );
        }
        for id in ids {
            let record = format!("{}{TERMINATOR}", json!({"type":3,"invocationId":id}));
            socket
                .send(Message::Text(record.into()))
                .await
                .unwrap_or_else(|e| panic!("complete: {e}"));
        }
        assert!(wait_for_client_close(&mut socket).await);
    });
    let realtime = client.realtime(Hub::Market);
    assert!(realtime.connect().await.is_ok());
    let session = realtime
        .session()
        .unwrap_or_else(|e| panic!("session: {e}"));
    let generation = session.generation();
    let mut tasks = tokio::task::JoinSet::new();
    for index in 0..count {
        let handle = session.clone();
        tasks.spawn(async move {
            let contract = ContractId::new(format!("CON.F.SYNTHETIC.{index}"))
                .unwrap_or_else(|e| panic!("contract: {e}"));
            handle.subscribe_contract_quotes(&contract).await
        });
    }
    let outcome = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(result) = tasks.join_next().await {
            assert!(matches!(result, Ok(Ok(()))), "{result:?}");
        }
    })
    .await;
    assert!(
        outcome.is_ok(),
        "concurrent subscription batch did not complete"
    );
    assert_eq!(
        realtime
            .session()
            .unwrap_or_else(|e| panic!("session: {e}"))
            .generation(),
        generation
    );
    assert!(realtime.disconnect().await.is_ok());
    server.await.unwrap_or_else(|e| panic!("server: {e}"));
}

#[test]
fn invalid_realtime_queue_and_deadline_settings_fail_before_runtime_construction() {
    fn builder() -> projectx_client::ClientBuilder {
        Client::builder(
            Credentials::new("synthetic", "synthetic")
                .unwrap_or_else(|e| panic!("credentials: {e}")),
        )
    }
    for capacity in [0, usize::MAX] {
        assert!(
            builder()
                .realtime_writer_capacity(capacity)
                .build()
                .is_err()
        );
        assert!(
            builder()
                .realtime_pending_invocation_capacity(capacity)
                .build()
                .is_err()
        );
    }
    for timeout in [Duration::ZERO, Duration::MAX] {
        assert!(
            builder()
                .realtime_invocation_timeout(timeout)
                .build()
                .is_err()
        );
    }
}

async fn exercise_malformed_record_gaps_on_the_user_hub(
    records: String,
    expected: &[RealtimeEvent],
) {
    let http = MockServer::start_async().await;
    let _login = http
        .mock_async(|when, then| {
            when.method(POST).path("/api/Auth/loginKey");
            then.status(200)
                .json_body(json!({"success":true,"errorCode":0,"token":"synthetic"}));
        })
        .await;
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|e| panic!("bind: {e}"));
    let address = listener
        .local_addr()
        .unwrap_or_else(|e| panic!("address: {e}"));
    let server = tokio::spawn(async move {
        let (mut socket, _) = accept_socket(&listener).await;
        complete_handshake(&mut socket).await;
        while let Some(Ok(message)) = socket.next().await {
            match message {
                Message::Text(text) => {
                    let value: Value = serde_json::from_str(text.trim_end_matches(TERMINATOR))
                        .unwrap_or_else(|e| panic!("request: {e}"));
                    let Some(id) = value.get("invocationId") else {
                        continue;
                    };
                    let completion = json!({"type":3,"invocationId":id});
                    let data = if value["target"] == "Trigger" {
                        records.clone()
                    } else {
                        format!("{}{TERMINATOR}", json!({"type":42,"after":true}))
                    };
                    socket
                        .send(Message::Text(
                            format!("{data}{completion}{TERMINATOR}").into(),
                        ))
                        .await
                        .unwrap_or_else(|e| panic!("response: {e}"));
                }
                Message::Close(_) => {
                    let _ = socket.flush().await;
                    break;
                }
                _ => {}
            }
        }
    });
    let client = fixture_builder(&http, address)
        .build()
        .unwrap_or_else(|e| panic!("client: {e}"));
    authenticate_fixture(&client).await;
    let realtime = client.realtime(Hub::User);
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("receiver"));
    assert!(realtime.connect().await.is_ok());
    let first = events
        .recv_message()
        .await
        .unwrap_or_else(|| panic!("connected"));
    assert_eq!(first.event, RealtimeEvent::Connected);
    let session = realtime
        .session()
        .unwrap_or_else(|e| panic!("session: {e}"));
    assert_eq!(session.generation(), first.generation);
    assert!(session.invoke("Trigger", &[]).await.is_ok());
    assert!(session.invoke("Healthy", &[]).await.is_ok());
    assert_eq!(events.queued_event_count(), expected.len() + 1);
    for expected_event in expected {
        let message = events
            .recv_message()
            .await
            .unwrap_or_else(|| panic!("record around a malformed user record"));
        assert_eq!(message.generation, first.generation);
        assert_eq!(&message.event, expected_event);
    }
    assert!(realtime.is_connected());
    let after = events
        .recv_message()
        .await
        .unwrap_or_else(|| panic!("continued data"));
    assert_eq!(after.generation, first.generation);
    assert_eq!(
        after.event,
        RealtimeEvent::Message(json!({"type":42,"after":true}))
    );
    assert!(realtime.disconnect().await.is_ok());
    assert_eq!(events.recv().await, Some(RealtimeEvent::Disconnected));
    server.await.unwrap_or_else(|e| panic!("server: {e}"));
}

#[tokio::test]
async fn malformed_record_reports_user_loss_and_preserves_both_hubs_suffix() {
    let broken_batch = format!(
        "{}{TERMINATOR}{{broken}}{TERMINATOR}{}{TERMINATOR}",
        json!({"type":42,"sequence":"before"}),
        json!({"type":42,"sequence":"after"}),
    );
    // The market hub skips the bad row and retains both neighbors.
    exercise_malformed_records_skipped(broken_batch.clone(), 2).await;
    // A skipped account row remains explicit between its neighboring records.
    exercise_malformed_record_gaps_on_the_user_hub(
        broken_batch,
        &[
            RealtimeEvent::Message(json!({"type":42,"sequence":"before"})),
            RealtimeEvent::TransportGap,
            RealtimeEvent::Message(json!({"type":42,"sequence":"after"})),
        ],
    )
    .await;
}

#[tokio::test]
async fn unterminated_trailing_record_latches_a_gap_on_the_user_hub() {
    let http = MockServer::start_async().await;
    let _login = http
        .mock_async(|when, then| {
            when.method(POST).path("/api/Auth/loginKey");
            then.status(200)
                .json_body(json!({"success":true,"errorCode":0,"token":"synthetic"}));
        })
        .await;
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|e| panic!("bind: {e}"));
    let address = listener
        .local_addr()
        .unwrap_or_else(|e| panic!("address: {e}"));
    let server = tokio::spawn(async move {
        let (mut socket, _) = accept_socket(&listener).await;
        complete_handshake(&mut socket).await;
        let mut tail_pushed = false;
        while let Some(Ok(message)) = socket.next().await {
            match message {
                Message::Text(text) => {
                    let value: Value = serde_json::from_str(text.trim_end_matches(TERMINATOR))
                        .unwrap_or_else(|e| panic!("request: {e}"));
                    let Some(id) = value.get("invocationId") else {
                        continue;
                    };
                    let completion = json!({"type":3,"invocationId":id});
                    let data = if value["target"] == "Trigger" {
                        format!("{}{TERMINATOR}", json!({"type":42,"sequence":"before"}))
                    } else {
                        format!("{}{TERMINATOR}", json!({"type":42,"after":true}))
                    };
                    socket
                        .send(Message::Text(
                            format!("{data}{completion}{TERMINATOR}").into(),
                        ))
                        .await
                        .unwrap_or_else(|e| panic!("response: {e}"));
                    if value["target"] == "Trigger" && !tail_pushed {
                        tail_pushed = true;
                        // One provider record arrives without its terminator.
                        socket
                            .send(Message::Text("{\"type\":42,\"tail\":true}".into()))
                            .await
                            .unwrap_or_else(|e| panic!("tail: {e}"));
                    }
                }
                Message::Close(_) => {
                    let _ = socket.flush().await;
                    break;
                }
                _ => {}
            }
        }
    });
    let client = fixture_builder(&http, address)
        .build()
        .unwrap_or_else(|e| panic!("client: {e}"));
    authenticate_fixture(&client).await;
    let realtime = client.realtime(Hub::User);
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("receiver"));
    assert!(realtime.connect().await.is_ok());
    let first = events
        .recv_message()
        .await
        .unwrap_or_else(|| panic!("connected"));
    assert_eq!(first.event, RealtimeEvent::Connected);
    let session = realtime
        .session()
        .unwrap_or_else(|e| panic!("session: {e}"));
    assert!(session.invoke("Trigger", &[]).await.is_ok());
    let before = events
        .recv_message()
        .await
        .unwrap_or_else(|| panic!("before"));
    assert_eq!(
        before.event,
        RealtimeEvent::Message(json!({"type":42,"sequence":"before"}))
    );
    // Wait for later input before consuming the ordered loss notification.
    assert!(session.invoke("Healthy", &[]).await.is_ok());
    let gap = events.recv_message().await.unwrap_or_else(|| panic!("gap"));
    assert_eq!(gap.generation, first.generation);
    assert_eq!(gap.event, RealtimeEvent::TransportGap);
    let after = events
        .recv_message()
        .await
        .unwrap_or_else(|| panic!("continued data"));
    assert_eq!(
        after.event,
        RealtimeEvent::Message(json!({"type":42,"after":true}))
    );
    assert!(realtime.is_connected());
    assert!(realtime.disconnect().await.is_ok());
    assert_eq!(events.recv().await, Some(RealtimeEvent::Disconnected));
    server.await.unwrap_or_else(|e| panic!("server: {e}"));
}

async fn bind_fixture_listener() -> (TcpListener, std::net::SocketAddr) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|error| panic!("fixture listener must bind: {error}"));
    let address = listener
        .local_addr()
        .unwrap_or_else(|error| panic!("fixture listener must have an address: {error}"));
    (listener, address)
}

fn drain_uris(received: &mut mpsc::UnboundedReceiver<String>) -> Vec<String> {
    std::iter::from_fn(|| received.try_recv().ok()).collect()
}

async fn mock_login_and_validate<'a>(
    http: &'a MockServer,
    token: &str,
) -> (httpmock::Mock<'a>, httpmock::Mock<'a>) {
    let login = http
        .mock_async(|when, then| {
            when.method(POST).path("/api/Auth/loginKey");
            then.status(200).json_body(json!({
                "success": true,
                "errorCode": 0,
                "token": token
            }));
        })
        .await;
    let validate = http
        .mock_async(|when, then| {
            when.method(POST).path("/api/Auth/validate");
            then.status(200)
                .json_body(json!({"success": true, "errorCode": 0}));
        })
        .await;
    (login, validate)
}

async fn answer_one_invocation(socket: &mut WebSocketStream<tokio::net::TcpStream>) -> bool {
    // Returns false when the socket ends. Non-invocation frames (SignalR
    // keepalives, pings) need no fixture reply.
    loop {
        match socket.next().await {
            Some(Ok(Message::Text(frame))) => {
                let payload: Value = serde_json::from_str(frame.trim_end_matches(TERMINATOR))
                    .unwrap_or_else(|error| panic!("fixture frame must be JSON: {error}"));
                let Some(invocation_id) = payload.get("invocationId").and_then(Value::as_str)
                else {
                    continue;
                };
                socket
                    .send(Message::Text(
                        format!(
                            "{}{}",
                            json!({"type": 3, "invocationId": invocation_id}),
                            TERMINATOR
                        )
                        .into(),
                    ))
                    .await
                    .unwrap_or_else(|error| panic!("fixture completion must send: {error}"));
                return true;
            }
            Some(Ok(Message::Close(_))) => {
                socket
                    .flush()
                    .await
                    .unwrap_or_else(|error| panic!("close response must flush: {error}"));
                return false;
            }
            Some(Err(_)) | None => return false,
            Some(Ok(_)) => {}
        }
    }
}

async fn answer_invocations_until_close(socket: &mut WebSocketStream<tokio::net::TcpStream>) {
    while answer_one_invocation(socket).await {}
}

fn spawn_user_hub_only_server(
    listener: TcpListener,
    uri_tx: mpsc::UnboundedSender<String>,
    drop_first_rx: oneshot::Receiver<()>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let (mut first, first_uri) = accept_socket(&listener).await;
        uri_tx
            .send(first_uri)
            .unwrap_or_else(|_| panic!("fixture URI report must send"));
        complete_handshake(&mut first).await;
        assert!(answer_one_invocation(&mut first).await);
        first
            .send(Message::Text(
                format!(
                    "{}{}",
                    json!({
                        "type": 1,
                        "target": "GatewayUserAccount",
                        "arguments": [{"id": 42, "name": "synthetic", "balance": 1.5}],
                    }),
                    TERMINATOR
                )
                .into(),
            ))
            .await
            .unwrap_or_else(|error| panic!("fixture account push must send: {error}"));
        // Hold the socket until the test asks for a drop, answering any
        // further subscriptions meanwhile.
        let mut drop_first_rx = drop_first_rx;
        loop {
            tokio::select! {
                answered = answer_one_invocation(&mut first) => {
                    if !answered {
                        return;
                    }
                }
                signal = &mut drop_first_rx => {
                    signal.unwrap_or_else(|error| panic!("drop signal must arrive: {error}"));
                    break;
                }
            }
        }
        first
            .close(None)
            .await
            .unwrap_or_else(|error| panic!("fixture first socket must close: {error}"));

        let (mut second, second_uri) = accept_socket(&listener).await;
        uri_tx
            .send(second_uri)
            .unwrap_or_else(|_| panic!("fixture URI report must send"));
        complete_handshake(&mut second).await;
        answer_invocations_until_close(&mut second).await;
    })
}

#[tokio::test]
async fn held_user_receiver_preserves_each_loss_and_the_valid_suffix() {
    let records = format!(
        "{}{TERMINATOR}{{broken}}{TERMINATOR}{}{TERMINATOR}{{broken}}{TERMINATOR}{}{TERMINATOR}",
        json!({"type":42,"sequence":"A"}),
        json!({"type":42,"sequence":"B"}),
        json!({"type":42,"sequence":"C"}),
    );
    exercise_malformed_record_gaps_on_the_user_hub(
        records,
        &[
            RealtimeEvent::Message(json!({"type":42,"sequence":"A"})),
            RealtimeEvent::TransportGap,
            RealtimeEvent::Message(json!({"type":42,"sequence":"B"})),
            RealtimeEvent::TransportGap,
            RealtimeEvent::Message(json!({"type":42,"sequence":"C"})),
        ],
    )
    .await;
}

#[tokio::test]
async fn user_hub_only_connection_never_opens_the_market_hub() {
    let http = MockServer::start_async().await;
    let _mocks = mock_login_and_validate(&http, "user-only-synthetic-token").await;

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|error| panic!("fixture listener must bind: {error}"));
    let address = listener
        .local_addr()
        .unwrap_or_else(|error| panic!("fixture listener must have an address: {error}"));
    let (uri_tx, mut uri_rx) = mpsc::unbounded_channel();
    let (drop_first_tx, drop_first_rx) = oneshot::channel();
    let server = spawn_user_hub_only_server(listener, uri_tx, drop_first_rx);

    let client = fixture_client(&http, address);
    authenticate_fixture(&client).await;
    // The market hub is optional: this client is never even constructed.
    let realtime = client.realtime(Hub::User);
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("event receiver must be available once"));
    realtime
        .connect()
        .await
        .unwrap_or_else(|error| panic!("user hub must connect: {error}"));
    assert!(matches!(
        events.recv().await,
        Some(RealtimeEvent::Connected)
    ));
    realtime
        .subscribe_accounts()
        .await
        .unwrap_or_else(|error| panic!("account subscription must complete: {error}"));
    let account =
        AccountId::new(42).unwrap_or_else(|error| panic!("fixture account must be valid: {error}"));
    realtime
        .subscribe_orders(account)
        .await
        .unwrap_or_else(|error| panic!("order subscription must complete: {error}"));
    let pushed = events
        .recv()
        .await
        .unwrap_or_else(|| panic!("the account push must arrive"));
    let RealtimeEvent::Invocation(invocation) = pushed else {
        panic!("expected the account invocation, got {pushed:?}");
    };
    assert_eq!(invocation.target(), "GatewayUserAccount");
    // REST session work is unaffected by the absent market hub.
    client
        .validate_session()
        .await
        .unwrap_or_else(|error| panic!("session validation must succeed: {error}"));

    drop_first_tx
        .send(())
        .unwrap_or_else(|()| panic!("fixture drop signal must send"));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), events.recv()).await,
        Ok(Some(RealtimeEvent::Disconnected))
    ));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(8), events.recv()).await,
        Ok(Some(RealtimeEvent::Reconnected))
    ));
    realtime
        .subscribe_accounts()
        .await
        .unwrap_or_else(|error| panic!("replayed subscription must complete: {error}"));
    realtime
        .disconnect()
        .await
        .unwrap_or_else(|error| panic!("user hub must disconnect: {error}"));
    server
        .await
        .unwrap_or_else(|error| panic!("fixture server must join: {error}"));

    let uris = drain_uris(&mut uri_rx);
    assert_eq!(uris.len(), 2, "connect and reconnect upgrades: {uris:?}");
    for uri in &uris {
        assert!(
            uri.starts_with("/hubs/user"),
            "a user-hub-only client must never upgrade the market hub: {uri}"
        );
        assert!(has_token(uri, "user-only-synthetic-token"));
    }
}

fn spawn_market_replacement_server(
    listener: TcpListener,
    uri_tx: mpsc::UnboundedSender<String>,
    replace_rx: oneshot::Receiver<()>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let (mut market, market_uri) = accept_socket(&listener).await;
        uri_tx
            .send(market_uri)
            .unwrap_or_else(|_| panic!("fixture URI report must send"));
        complete_handshake(&mut market).await;

        let (mut user, user_uri) = accept_socket(&listener).await;
        uri_tx
            .send(user_uri)
            .unwrap_or_else(|_| panic!("fixture URI report must send"));
        complete_handshake(&mut user).await;
        let user_task = tokio::spawn(async move {
            answer_invocations_until_close(&mut user).await;
        });

        let mut replace_rx = replace_rx;
        loop {
            tokio::select! {
                answered = answer_one_invocation(&mut market) => {
                    if !answered {
                        return;
                    }
                }
                signal = &mut replace_rx => {
                    signal.unwrap_or_else(|error| panic!("replace signal must arrive: {error}"));
                    break;
                }
            }
        }
        // The provider keeps the replaced socket open and stops the data;
        // the client must close the old generation itself.
        market
            .send(Message::Text(
                format!(
                    "{}{}",
                    json!({"type": 1, "target": "GatewayMarketDataReplaced", "arguments": []}),
                    TERMINATOR
                )
                .into(),
            ))
            .await
            .unwrap_or_else(|error| panic!("replacement notice must send: {error}"));
        assert!(
            wait_for_client_close(&mut market).await,
            "the client must close the replaced market socket"
        );

        let (mut replacement, replacement_uri) = accept_socket(&listener).await;
        uri_tx
            .send(replacement_uri)
            .unwrap_or_else(|_| panic!("fixture URI report must send"));
        complete_handshake(&mut replacement).await;
        answer_invocations_until_close(&mut replacement).await;
        user_task
            .await
            .unwrap_or_else(|error| panic!("user socket task must join: {error}"));
    })
}

#[tokio::test]
async fn market_replacement_keeps_the_user_hub_and_rest_session_working() {
    let http = MockServer::start_async().await;
    let _mocks = mock_login_and_validate(&http, "replacement-synthetic-token").await;

    let (listener, address) = bind_fixture_listener().await;
    let (uri_tx, mut uri_rx) = mpsc::unbounded_channel();
    let (replace_tx, replace_rx) = oneshot::channel();
    let server = spawn_market_replacement_server(listener, uri_tx, replace_rx);

    let client = fixture_client(&http, address);
    authenticate_fixture(&client).await;
    let market = client.realtime(Hub::Market);
    let user = client.realtime(Hub::User);
    let mut market_events = market
        .take_event_receiver()
        .unwrap_or_else(|| panic!("market receiver must be available once"));
    let mut user_events = user
        .take_event_receiver()
        .unwrap_or_else(|| panic!("user receiver must be available once"));
    market
        .connect()
        .await
        .unwrap_or_else(|error| panic!("market hub must connect: {error}"));
    user.connect()
        .await
        .unwrap_or_else(|error| panic!("user hub must connect: {error}"));
    assert!(matches!(
        market_events.recv().await,
        Some(RealtimeEvent::Connected)
    ));
    assert!(matches!(
        user_events.recv().await,
        Some(RealtimeEvent::Connected)
    ));
    user.subscribe_accounts()
        .await
        .unwrap_or_else(|error| panic!("account subscription must complete: {error}"));
    let contract = ContractId::new("CON.F.US.MNQ.M26")
        .unwrap_or_else(|error| panic!("fixture contract must be valid: {error}"));
    market
        .subscribe_contract_quotes(&contract)
        .await
        .unwrap_or_else(|error| panic!("quote subscription must complete: {error}"));

    replace_tx
        .send(())
        .unwrap_or_else(|()| panic!("fixture replace signal must send"));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), market_events.recv()).await,
        Ok(Some(RealtimeEvent::MarketDataReplaced))
    ));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), market_events.recv()).await,
        Ok(Some(RealtimeEvent::Disconnected))
    ));
    // Replacement is not revocation: the independent user hub keeps its
    // generation and subscriptions, and the REST session still validates.
    assert!(user.is_connected());
    user.subscribe_accounts()
        .await
        .unwrap_or_else(|error| panic!("user hub must still answer: {error}"));
    client
        .validate_session()
        .await
        .unwrap_or_else(|error| panic!("session must still validate: {error}"));

    // The other session keeps the stream across a full watchdog interval.
    let mut uris = drain_uris(&mut uri_rx);
    assert!(
        tokio::time::timeout(Duration::from_secs(6), uri_rx.recv())
            .await
            .is_err(),
        "recovery must not take the market stream back"
    );
    assert!(matches!(
        market.subscribe_contract_quotes(&contract).await,
        Err(RealtimeError::NotConnected)
    ));

    // Only a deliberate connect takes it back.
    market
        .connect()
        .await
        .unwrap_or_else(|error| panic!("an explicit connect must resume: {error}"));
    assert!(matches!(
        market_events.recv().await,
        Some(RealtimeEvent::Connected)
    ));
    market
        .subscribe_contract_quotes(&contract)
        .await
        .unwrap_or_else(|error| panic!("replayed subscription must complete: {error}"));
    market
        .disconnect()
        .await
        .unwrap_or_else(|error| panic!("market hub must disconnect: {error}"));
    user.disconnect()
        .await
        .unwrap_or_else(|error| panic!("user hub must disconnect: {error}"));
    server
        .await
        .unwrap_or_else(|error| panic!("fixture server must join: {error}"));

    uris.extend(drain_uris(&mut uri_rx));
    assert_eq!(uris.len(), 3, "market, user, replacement market: {uris:?}");
    assert!(uris[0].starts_with("/hubs/market"));
    assert!(uris[1].starts_with("/hubs/user"));
    assert!(uris[2].starts_with("/hubs/market"));
    for uri in &uris {
        assert!(has_token(uri, "replacement-synthetic-token"));
    }
}

fn spawn_revocation_server(
    listener: TcpListener,
    uri_tx: mpsc::UnboundedSender<String>,
    revoke_rx: oneshot::Receiver<()>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let (mut first, first_uri) = accept_socket(&listener).await;
        uri_tx
            .send(first_uri)
            .unwrap_or_else(|_| panic!("fixture URI report must send"));
        complete_handshake(&mut first).await;

        let mut revoke_rx = revoke_rx;
        loop {
            tokio::select! {
                answered = answer_one_invocation(&mut first) => {
                    if !answered {
                        return;
                    }
                }
                signal = &mut revoke_rx => {
                    signal.unwrap_or_else(|error| panic!("revoke signal must arrive: {error}"));
                    break;
                }
            }
        }
        first
            .send(Message::Text(
                format!(
                    "{}{}",
                    json!({
                        "type": 1,
                        "target": "GatewayLogout",
                        "arguments": ["Multiple sessions detected (synthetic)"],
                    }),
                    TERMINATOR
                )
                .into(),
            ))
            .await
            .unwrap_or_else(|error| panic!("revocation notice must send: {error}"));
        first
            .close(None)
            .await
            .unwrap_or_else(|error| panic!("fixture revoked socket must close: {error}"));

        let (mut second, second_uri) = accept_socket(&listener).await;
        uri_tx
            .send(second_uri)
            .unwrap_or_else(|_| panic!("fixture URI report must send"));
        complete_handshake(&mut second).await;
        answer_invocations_until_close(&mut second).await;
    })
}

#[tokio::test]
async fn revocation_fences_the_session_until_reauthentication() {
    let http = MockServer::start_async().await;
    // The login mock returns the same token text on the second login;
    // release must therefore come from the new provider session, not
    // from changed token bytes.
    let _login = http
        .mock_async(|when, then| {
            when.method(POST).path("/api/Auth/loginKey");
            then.status(200).json_body(json!({
                "success": true,
                "errorCode": 0,
                "token": "revocation-synthetic-token"
            }));
        })
        .await;

    let (listener, address) = bind_fixture_listener().await;
    let (uri_tx, mut uri_rx) = mpsc::unbounded_channel();
    let (revoke_tx, revoke_rx) = oneshot::channel();
    let server = spawn_revocation_server(listener, uri_tx, revoke_rx);

    let client = fixture_client(&http, address);
    authenticate_fixture(&client).await;
    let realtime = client.realtime(Hub::User);
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("event receiver must be available once"));
    realtime
        .connect()
        .await
        .unwrap_or_else(|error| panic!("user hub must connect: {error}"));
    assert!(matches!(
        events.recv().await,
        Some(RealtimeEvent::Connected)
    ));
    let first_uri = tokio::time::timeout(Duration::from_secs(2), uri_rx.recv())
        .await
        .unwrap_or_else(|_| panic!("the first upgrade must be reported"))
        .unwrap_or_else(|| panic!("the first upgrade URI must arrive"));
    assert!(first_uri.starts_with("/hubs/user"));
    realtime
        .subscribe_accounts()
        .await
        .unwrap_or_else(|error| panic!("account subscription must complete: {error}"));

    revoke_tx
        .send(())
        .unwrap_or_else(|()| panic!("fixture revoke signal must send"));
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), events.recv())
            .await
            .unwrap_or_else(|_| panic!("the revocation must arrive")),
        Some(RealtimeEvent::SessionRevoked {
            reason: Some("Multiple sessions detected (synthetic)".to_owned())
        })
    );
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), events.recv()).await,
        Ok(Some(RealtimeEvent::Disconnected))
    ));
    // The revoked session is refused locally, before any upgrade.
    assert!(matches!(
        realtime.connect().await,
        Err(RealtimeError::SessionRevoked)
    ));
    // A call on the ended hub, and on one that never connected, says why.
    assert!(matches!(
        realtime.subscribe_accounts().await,
        Err(RealtimeError::SessionRevoked)
    ));
    assert!(matches!(
        client
            .realtime(Hub::Market)
            .invoke("SyntheticTarget", &[])
            .await,
        Err(RealtimeError::SessionRevoked)
    ));
    // Background recovery stays silent across a full watchdog interval:
    // no repeated attempts with the revoked token.
    assert!(
        tokio::time::timeout(Duration::from_secs(6), uri_rx.recv())
            .await
            .is_err(),
        "no upgrade may be attempted with a token from the revoked session"
    );

    authenticate_fixture(&client).await;
    let second_uri = tokio::time::timeout(Duration::from_secs(8), uri_rx.recv())
        .await
        .unwrap_or_else(|_| panic!("recovery must resume after reauthentication"))
        .unwrap_or_else(|| panic!("the recovery upgrade URI must arrive"));
    assert!(second_uri.starts_with("/hubs/user"));
    assert!(has_token(&second_uri, "revocation-synthetic-token"));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), events.recv()).await,
        Ok(Some(RealtimeEvent::Reconnected))
    ));
    realtime
        .subscribe_accounts()
        .await
        .unwrap_or_else(|error| panic!("replayed subscription must complete: {error}"));
    realtime
        .disconnect()
        .await
        .unwrap_or_else(|error| panic!("user hub must disconnect: {error}"));
    server
        .await
        .unwrap_or_else(|error| panic!("fixture server must join: {error}"));
}

#[tokio::test]
async fn recovery_resumes_after_a_rest_401_and_reauthentication() {
    let http = MockServer::start_async().await;
    let (_login, _validate) = mock_login_and_validate(&http, "unauthorized-synthetic-token").await;
    let _accounts = http
        .mock_async(|when, then| {
            when.method(POST).path("/api/Account/search");
            then.status(401).json_body(json!({"success": false}));
        })
        .await;
    let (listener, address) = bind_fixture_listener().await;
    let (end_tx, end_rx) = oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        let (mut first, _) = accept_socket(&listener).await;
        complete_handshake(&mut first).await;
        end_rx
            .await
            .unwrap_or_else(|error| panic!("end signal must arrive: {error}"));
        first
            .close(None)
            .await
            .unwrap_or_else(|error| panic!("fixture socket must close: {error}"));
        let (mut second, _) = accept_socket(&listener).await;
        complete_handshake(&mut second).await;
        answer_invocations_until_close(&mut second).await;
    });

    let client = fixture_client(&http, address);
    authenticate_fixture(&client).await;
    let realtime = client.realtime(Hub::User);
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("event receiver must be available once"));
    realtime
        .connect()
        .await
        .unwrap_or_else(|error| panic!("user hub must connect: {error}"));
    assert_eq!(events.recv().await, Some(RealtimeEvent::Connected));

    // The 401 ends the REST session, then the venue ends the socket.
    assert!(matches!(
        client.search_active_accounts().await,
        Err(projectx_client::Error::UnexpectedStatus { status: 401 })
    ));
    end_tx
        .send(())
        .unwrap_or_else(|()| panic!("fixture end signal must send"));
    assert_eq!(events.recv().await, Some(RealtimeEvent::Disconnected));

    // Recovery waits out several watchdog intervals without a token.
    tokio::time::pause();
    assert!(
        tokio::time::timeout(Duration::from_secs(21), events.recv())
            .await
            .is_err(),
        "no connection event may arrive while there is no token"
    );
    tokio::time::resume();
    // An explicit connect still says why it cannot proceed.
    assert!(matches!(
        realtime.connect().await,
        Err(RealtimeError::MissingAuthToken)
    ));

    authenticate_fixture(&client).await;
    // Reach the next watchdog tick, then let the real socket connect.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(5)).await;
    tokio::time::resume();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(8), events.recv())
            .await
            .unwrap_or_else(|_| panic!("recovery must resume after reauthentication")),
        Some(RealtimeEvent::Reconnected)
    );
    realtime
        .disconnect()
        .await
        .unwrap_or_else(|error| panic!("user hub must disconnect: {error}"));
    server
        .await
        .unwrap_or_else(|error| panic!("fixture server must join: {error}"));
}

/// Accepts one connection and ends it, then answers every upgrade with HTTP 401
/// until one carries the `accepted` token.
async fn serve_hub_refusing_all_but(
    listener: TcpListener,
    accepted: &str,
    refused_tx: mpsc::UnboundedSender<()>,
) {
    use tokio::io::AsyncWriteExt as _;

    let (mut first, _) = accept_socket(&listener).await;
    complete_handshake(&mut first).await;
    first
        .close(None)
        .await
        .unwrap_or_else(|error| panic!("fixture socket must close: {error}"));
    // Every upgrade that carries the refused token gets a 401.
    loop {
        let (stream, _) = listener
            .accept()
            .await
            .unwrap_or_else(|error| panic!("fixture hub must accept: {error}"));
        let mut head = [0_u8; 1_024];
        let read = stream
            .peek(&mut head)
            .await
            .unwrap_or_else(|error| panic!("fixture request must read: {error}"));
        if String::from_utf8_lossy(&head[..read]).contains(accepted) {
            let mut socket = tokio_tungstenite::accept_async(stream)
                .await
                .unwrap_or_else(|error| panic!("fixture websocket must upgrade: {error}"));
            complete_handshake(&mut socket).await;
            answer_invocations_until_close(&mut socket).await;
            return;
        }
        refused_tx
            .send(())
            .unwrap_or_else(|_| panic!("fixture refusal report must send"));
        // Closing with the request unread could reset the connection.
        let (mut stream, _) = read_request_head(stream).await;
        stream
            .write_all(
                b"HTTP/1.1 401 Unauthorized\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
            )
            .await
            .unwrap_or_else(|error| panic!("fixture refusal must write: {error}"));
    }
}

#[tokio::test]
async fn recovery_slows_down_for_a_refused_token_and_resumes_with_a_new_login() {
    const REFUSED: &str = "refused-synthetic-token";
    const RENEWED: &str = "renewed-synthetic-token";

    let http = MockServer::start_async().await;
    let (login, _validate) = mock_login_and_validate(&http, REFUSED).await;
    let (listener, address) = bind_fixture_listener().await;
    let (refused_tx, mut refused_rx) = mpsc::unbounded_channel();
    let server = tokio::spawn(serve_hub_refusing_all_but(listener, RENEWED, refused_tx));

    let client = fixture_client(&http, address);
    authenticate_fixture(&client).await;
    let realtime = client.realtime(Hub::Market);
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("event receiver must be available once"));
    realtime
        .connect()
        .await
        .unwrap_or_else(|error| panic!("market hub must connect: {error}"));
    assert_eq!(events.recv().await, Some(RealtimeEvent::Connected));
    assert_eq!(events.recv().await, Some(RealtimeEvent::Disconnected));

    // The next watchdog tick presents the token and learns it is refused.
    tokio::time::timeout(Duration::from_secs(8), refused_rx.recv())
        .await
        .unwrap_or_else(|_| panic!("recovery must try the token"));
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .unwrap_or_else(|_| panic!("the caller must learn of the refusal")),
        Some(RealtimeEvent::AuthTokenRefused)
    );
    // An explicit connect asks the hub again and names the refusal.
    assert!(matches!(
        realtime.connect().await,
        Err(RealtimeError::AuthTokenRefused)
    ));
    tokio::time::timeout(Duration::from_secs(5), refused_rx.recv())
        .await
        .unwrap_or_else(|_| panic!("an explicit connect must reach the hub"));
    // Recovery tries on the next watchdog tick, sits one out and tries again.
    // It then sits out three.
    let mut attempts = 0;
    for _ in 0..4 {
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(5)).await;
        tokio::time::resume();
        if tokio::time::timeout(Duration::from_millis(100), refused_rx.recv())
            .await
            .is_ok()
        {
            attempts += 1;
        }
    }
    assert_eq!(attempts, 2, "a refused token must be presented less often");

    login.delete_async().await;
    let _renewed = mock_login_and_validate(&http, RENEWED).await;
    authenticate_fixture(&client).await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(5)).await;
    tokio::time::resume();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(8), events.recv())
            .await
            .unwrap_or_else(|_| panic!("recovery must resume after reauthentication")),
        Some(RealtimeEvent::Reconnected)
    );
    realtime
        .disconnect()
        .await
        .unwrap_or_else(|error| panic!("market hub must disconnect: {error}"));
    server
        .await
        .unwrap_or_else(|error| panic!("fixture server must join: {error}"));
}

/// Completes the handshake of every connection and closes it at once, except
/// for the token `accepted`, as the User Hub did for a made-up token.
async fn serve_hub_closing_all_but(listener: TcpListener, accepted: &'static str) -> usize {
    let mut closed = 0;
    loop {
        let (stream, _) = listener
            .accept()
            .await
            .unwrap_or_else(|error| panic!("fixture hub must accept: {error}"));
        let mut head = [0_u8; 1_024];
        let read = stream
            .peek(&mut head)
            .await
            .unwrap_or_else(|error| panic!("fixture request must read: {error}"));
        let is_accepted = String::from_utf8_lossy(&head[..read]).contains(accepted);
        let mut socket = tokio_tungstenite::accept_async(stream)
            .await
            .unwrap_or_else(|error| panic!("fixture websocket must upgrade: {error}"));
        complete_handshake(&mut socket).await;
        if is_accepted {
            answer_invocations_until_close(&mut socket).await;
            return closed;
        }
        closed += 1;
        socket
            .send(Message::Text("{\"type\":7}\u{001e}".into()))
            .await
            .unwrap_or_else(|error| panic!("fixture close record must send: {error}"));
        let _ = socket.close(None).await;
    }
}

#[tokio::test]
async fn a_hub_that_closes_every_connection_is_reported_once_until_one_lasts() {
    const CLOSED: &str = "closed-synthetic-token";
    const RENEWED: &str = "renewed-synthetic-token";

    let http = MockServer::start_async().await;
    let (login, _validate) = mock_login_and_validate(&http, CLOSED).await;
    let (listener, address) = bind_fixture_listener().await;
    let server = tokio::spawn(serve_hub_closing_all_but(listener, RENEWED));

    let client = fixture_client(&http, address);
    authenticate_fixture(&client).await;
    let realtime = client.realtime(Hub::User);
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("event receiver must be available once"));
    realtime
        .connect()
        .await
        .unwrap_or_else(|error| panic!("user hub must connect: {error}"));
    for expected in [
        RealtimeEvent::Connected,
        RealtimeEvent::Disconnected,
        // The next watchdog tick meets the same answer.
        RealtimeEvent::ClosedAfterHandshake,
    ] {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(8), events.recv())
                .await
                .unwrap_or_else(|_| panic!("{expected:?} must arrive")),
            Some(expected)
        );
    }
    assert!(matches!(
        realtime.connect().await,
        Err(RealtimeError::ClosedAfterHandshake)
    ));
    for _ in 0..3 {
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(5)).await;
        tokio::time::resume();
        assert!(
            tokio::time::timeout(Duration::from_millis(100), events.recv())
                .await
                .is_err(),
            "a hub that keeps closing must not send more events"
        );
    }

    login.delete_async().await;
    let _renewed = mock_login_and_validate(&http, RENEWED).await;
    authenticate_fixture(&client).await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(5)).await;
    tokio::time::resume();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(8), events.recv())
            .await
            .unwrap_or_else(|_| panic!("recovery must resume with the new login")),
        Some(RealtimeEvent::Reconnected)
    );
    realtime
        .disconnect()
        .await
        .unwrap_or_else(|error| panic!("user hub must disconnect: {error}"));
    // The first connection, the explicit one and four by recovery.
    assert_eq!(
        server
            .await
            .unwrap_or_else(|error| panic!("fixture server must join: {error}")),
        6
    );
}

/// Reads one HTTP request up to the end of its headers.
async fn read_request_head(mut stream: tokio::net::TcpStream) -> (tokio::net::TcpStream, Vec<u8>) {
    use tokio::io::AsyncReadExt as _;

    let mut request = Vec::new();
    let mut chunk = [0_u8; 1_024];
    while !request.windows(4).any(|window| window == b"\r\n\r\n") {
        let read = stream
            .read(&mut chunk)
            .await
            .unwrap_or_else(|error| panic!("fixture request must read: {error}"));
        if read == 0 {
            break;
        }
        request.extend_from_slice(&chunk[..read]);
    }
    (stream, request)
}

#[tokio::test]
async fn connection_limit_upgrade_refusal_is_typed() {
    use tokio::io::AsyncWriteExt as _;

    let http = MockServer::start_async().await;
    let _login = http
        .mock_async(|when, then| {
            when.method(POST).path("/api/Auth/loginKey");
            then.status(200).json_body(json!({
                "success": true,
                "errorCode": 0,
                "token": "rate-limited-synthetic-token"
            }));
        })
        .await;

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|error| panic!("fixture listener must bind: {error}"));
    let address = listener
        .local_addr()
        .unwrap_or_else(|error| panic!("fixture listener must have an address: {error}"));
    let server = tokio::spawn(async move {
        let (stream, _) = listener
            .accept()
            .await
            .unwrap_or_else(|error| panic!("fixture socket must accept: {error}"));
        let (mut stream, request) = read_request_head(stream).await;
        // The raw request line identifies the market hub without the
        // fixture ever retaining the token-bearing query string.
        assert!(
            request
                .windows(b"/hubs/market".len())
                .any(|window| window == b"/hubs/market"),
            "the refused upgrade must target the market hub"
        );
        stream
            .write_all(
                b"HTTP/1.1 429 Too Many Requests\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
            )
            .await
            .unwrap_or_else(|error| panic!("fixture refusal must write: {error}"));
    });

    let client = fixture_client(&http, address);
    authenticate_fixture(&client).await;
    let realtime = client.realtime(Hub::Market);
    assert!(matches!(
        realtime.connect().await,
        Err(RealtimeError::ConnectionRateLimited)
    ));
    server
        .await
        .unwrap_or_else(|error| panic!("fixture server must join: {error}"));
}
