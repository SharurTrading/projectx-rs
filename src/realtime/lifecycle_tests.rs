// SPDX-FileCopyrightText: 2026 Kevin Monaghan
// SPDX-License-Identifier: MIT-0

//! Unit tests for connect, disconnect, watchdog, and generation lifecycle behavior.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use serde_json::json;
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;

use crate::ContractId;

use super::RealtimeClient;
use super::error::RealtimeError;
use super::event::{Hub, RealtimeEvent};
use super::event_flow::{PublishOutcome, RealtimeGeneration};
use super::invocation::SIGNALR_TERMINATOR;
use super::lifecycle::{
    CLOSE_TIMEOUT, ConnectClaim, DisconnectAction, Lifecycle, ProcessOutcome, RealtimeInner,
    Session,
};
use crate::token::TokenSession;

fn fixture_realtime() -> RealtimeClient {
    let credentials = crate::Credentials::new("user", "key")
        .unwrap_or_else(|error| panic!("fixture credentials must be valid: {error}"));
    let client = crate::Client::builder(credentials)
        .build()
        .unwrap_or_else(|error| panic!("fixture client must build: {error}"));
    client.realtime(Hub::Market)
}

fn install_connected_generation(inner: &Arc<RealtimeInner>, generation: u64) {
    let (writer, _writer_rx) = mpsc::channel(1);
    let session = Session {
        runtime: tokio::runtime::Handle::current(),
        generation,
        lineage: TokenSession::new(u128::from(generation)),
        writer,
        cancellation: CancellationToken::new(),
        close_failed: Arc::new(AtomicBool::new(false)),
        reader_task: tokio::spawn(std::future::pending::<Result<(), RealtimeError>>()),
        writer_task: tokio::spawn(std::future::pending::<Result<(), RealtimeError>>()),
    };
    let mut lifecycle = inner.lifecycle.lock();
    inner
        .event_flow
        .start_generation(generation)
        .unwrap_or_else(|error| panic!("fixture generation must start: {error}"));
    inner.generation.store(generation, Ordering::Release);
    *lifecycle = Lifecycle::Connected(session);
}

fn install_paused_connected_generation(
    inner: &Arc<RealtimeInner>,
    generation: u64,
) -> mpsc::Receiver<Message> {
    let (writer, writer_rx) = mpsc::channel(1);
    let session = Session {
        runtime: tokio::runtime::Handle::current(),
        generation,
        lineage: TokenSession::new(u128::from(generation)),
        writer,
        cancellation: CancellationToken::new(),
        close_failed: Arc::new(AtomicBool::new(false)),
        reader_task: tokio::spawn(std::future::pending::<Result<(), RealtimeError>>()),
        writer_task: tokio::spawn(std::future::pending::<Result<(), RealtimeError>>()),
    };
    let mut lifecycle = inner.lifecycle.lock();
    inner
        .event_flow
        .start_generation(generation)
        .unwrap_or_else(|error| panic!("fixture generation must start: {error}"));
    inner.generation.store(generation, Ordering::Release);
    *lifecycle = Lifecycle::Connected(session);
    writer_rx
}

#[test]
fn malformed_transport_frames_are_not_published_as_messages() {
    let credentials = crate::Credentials::new("user", "key")
        .unwrap_or_else(|error| panic!("fixture credentials must be valid: {error}"));
    let client = crate::Client::builder(credentials)
        .build()
        .unwrap_or_else(|error| panic!("fixture client must build: {error}"));
    let realtime = client.realtime(Hub::Market);
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("event receiver must be available"));

    for frame in [
        "{}\u{001e}",
        "{\"type\":\"1\"}\u{001e}",
        "{\"type\":3,\"invocationId\":1}\u{001e}",
        "{\"type\":3,\"invocationId\":\"1\",\"error\":null}\u{001e}",
        "{\"type\":3,\"invocationId\":\"1\",\"error\":\"x\",\"result\":null}\u{001e}",
        "{\"type\":7,\"error\":null}\u{001e}",
    ] {
        assert!(matches!(
            realtime
                .inner
                .process_record(1, frame.trim_end_matches(SIGNALR_TERMINATOR)),
            Err(RealtimeError::Protocol(_))
        ));
    }
    assert!(matches!(
        events.events.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
}

#[tokio::test]
async fn malformed_record_framing_is_rejected_before_publication() {
    let realtime = fixture_realtime();
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("event receiver must be available"));
    install_connected_generation(&realtime.inner, 1);

    for batch in [
        "{\"type\":1}",
        "{\"type\":1}\u{001e}\u{001e}{\"type\":1}\u{001e}",
        "\u{001e}{\"type\":1}\u{001e}",
        "\u{001e}",
    ] {
        assert!(matches!(
            realtime.inner.process_text(1, batch).await,
            Ok(ProcessOutcome::Continue)
        ));
    }
    assert!(matches!(
        events.events.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
}

#[tokio::test(start_paused = true)]
async fn disconnect_waiter_timeout_keeps_the_owner_session_fenced() {
    let realtime = fixture_realtime();
    let _writer_rx = install_paused_connected_generation(&realtime.inner, 1);
    let DisconnectAction::Close(owner_session) = realtime.inner.begin_disconnect() else {
        panic!("fixture owner must claim the connected session");
    };
    let waiter_client = realtime.clone();
    let waiter = tokio::spawn(async move { waiter_client.disconnect().await });
    tokio::task::yield_now().await;

    tokio::time::advance(CLOSE_TIMEOUT).await;
    let result = waiter
        .await
        .unwrap_or_else(|error| panic!("waiter must join: {error}"));
    assert!(matches!(result, Err(RealtimeError::Close)));
    assert!(matches!(
        *realtime.inner.lifecycle.lock(),
        Lifecycle::Closing {
            generation: 1,
            was_connected: true,
            ..
        }
    ));
    assert!(matches!(
        realtime.connect().await,
        Err(RealtimeError::AlreadyConnected)
    ));

    drop(owner_session);
    realtime.inner.finish_closing(1);
    assert!(matches!(
        *realtime.inner.lifecycle.lock(),
        Lifecycle::Disconnected
    ));
}

#[tokio::test(start_paused = true)]
async fn disconnect_waiter_timeout_keeps_the_connect_claim_fenced() {
    let realtime = fixture_realtime();
    let cancellation = realtime.inner.owner_cancel.child_token();
    *realtime.inner.lifecycle.lock() = Lifecycle::Connecting {
        generation: 1,
        cancellation: cancellation.clone(),
    };
    realtime.inner.generation.store(1, Ordering::Release);
    let owner_claim = ConnectClaim {
        inner: Arc::downgrade(&realtime.inner),
        generation: 1,
        cancellation,
        complete: false,
    };
    assert!(matches!(
        realtime.inner.begin_disconnect(),
        DisconnectAction::Wait { generation: 1, .. }
    ));
    let waiter_client = realtime.clone();
    let waiter = tokio::spawn(async move { waiter_client.disconnect().await });
    tokio::task::yield_now().await;

    tokio::time::advance(CLOSE_TIMEOUT).await;
    let result = waiter
        .await
        .unwrap_or_else(|error| panic!("waiter must join: {error}"));
    assert!(matches!(result, Err(RealtimeError::Close)));
    assert!(matches!(
        *realtime.inner.lifecycle.lock(),
        Lifecycle::Closing {
            generation: 1,
            was_connected: false,
            ..
        }
    ));
    assert!(matches!(
        realtime.connect().await,
        Err(RealtimeError::AlreadyConnected)
    ));

    drop(owner_claim);
    assert!(matches!(
        *realtime.inner.lifecycle.lock(),
        Lifecycle::Disconnected
    ));
}

#[tokio::test]
async fn ended_boundary_waits_for_both_socket_producers_to_drop() {
    struct Probe(Arc<AtomicUsize>);
    impl Drop for Probe {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let realtime = fixture_realtime();
    let stopped = Arc::new(AtomicUsize::new(0));
    let (release, wait) = oneshot::channel::<()>();
    let (writer, _writes) = mpsc::channel(1);
    let cancel = CancellationToken::new();
    let reader_probe = Probe(Arc::clone(&stopped));
    let writer_probe = Probe(Arc::clone(&stopped));
    let writer_cancel = cancel.clone();
    let session = Session {
        runtime: tokio::runtime::Handle::current(),
        generation: 1,
        lineage: TokenSession::new(1),
        writer,
        cancellation: cancel,
        close_failed: Arc::new(AtomicBool::new(false)),
        reader_task: tokio::spawn(async move {
            let _probe = reader_probe;
            let _ = wait.await;
            Ok(())
        }),
        writer_task: tokio::spawn(async move {
            let _probe = writer_probe;
            writer_cancel.cancelled().await;
            Ok(())
        }),
    };
    realtime
        .inner
        .event_flow
        .start_generation(1)
        .unwrap_or_else(|e| panic!("start: {e}"));
    *realtime.inner.lifecycle.lock() = Lifecycle::Connected(session);
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("receiver"));
    for sequence in 0..3 {
        assert!(matches!(
            realtime
                .inner
                .publish(1, RealtimeEvent::Message(json!({"sequence": sequence})),),
            Ok(PublishOutcome::Published)
        ));
    }
    realtime.inner.end_generation(1);
    for sequence in 0..3 {
        assert_eq!(
            events.recv().await,
            Some(RealtimeEvent::Message(json!({"sequence": sequence})))
        );
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(10), events.recv_message())
            .await
            .is_err()
    );
    assert!(stopped.load(Ordering::SeqCst) < 2);
    assert!(release.send(()).is_ok());
    let ended = events
        .recv_message()
        .await
        .unwrap_or_else(|| panic!("ended boundary"));
    assert_eq!(ended.generation, RealtimeGeneration(1));
    assert_eq!(ended.event, RealtimeEvent::Disconnected);
    assert_eq!(stopped.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn stale_close_frame_cannot_disable_the_replacement_watchdog() {
    let realtime = fixture_realtime();
    install_connected_generation(&realtime.inner, 2);
    realtime
        .inner
        .reconnect_enabled
        .store(true, Ordering::Release);
    realtime.inner.start_watchdog();
    assert!(
        realtime
            .inner
            .watchdog_task
            .lock()
            .as_ref()
            .is_some_and(|task| !task.is_finished())
    );

    assert_eq!(
        realtime
            .inner
            .process_text(1, "{\"type\":7,\"allowReconnect\":false}\u{001e}")
            .await
            .unwrap_or_else(|error| panic!("close frame must decode: {error}")),
        ProcessOutcome::Close
    );
    assert!(realtime.inner.reconnect_enabled.load(Ordering::Acquire));
    assert!(
        realtime
            .inner
            .watchdog_task
            .lock()
            .as_ref()
            .is_some_and(|task| !task.is_finished())
    );

    assert_eq!(
        realtime
            .inner
            .process_text(2, "{\"type\":7,\"allowReconnect\":false}\u{001e}")
            .await
            .unwrap_or_else(|error| panic!("close frame must decode: {error}")),
        ProcessOutcome::Close
    );
    assert!(realtime.inner.reconnect_enabled.load(Ordering::Acquire));
    assert!(realtime.inner.watchdog_task.lock().is_some());
}

#[tokio::test]
async fn typed_subscriptions_reject_the_wrong_hub_before_network_io() {
    let credentials = crate::Credentials::new("user", "key")
        .unwrap_or_else(|error| panic!("fixture credentials must be valid: {error}"));
    let client = crate::Client::builder(credentials)
        .build()
        .unwrap_or_else(|error| panic!("fixture client must build: {error}"));
    let market = client.realtime(Hub::Market);
    let user = client.realtime(Hub::User);
    let contract = ContractId::new("CON.F.US.MNQ.M26")
        .unwrap_or_else(|error| panic!("fixture contract must be valid: {error}"));

    assert!(matches!(
        market.subscribe_accounts().await,
        Err(RealtimeError::WrongHub)
    ));
    assert!(matches!(
        user.subscribe_contract_trades(&contract).await,
        Err(RealtimeError::WrongHub)
    ));
}

#[tokio::test]
async fn queued_loss_and_terminal_survive_a_later_connection_attempt() {
    let credentials = crate::Credentials::new("user", "key")
        .unwrap_or_else(|error| panic!("fixture credentials must be valid: {error}"));
    let client = crate::Client::builder(credentials)
        .build()
        .unwrap_or_else(|error| panic!("fixture client must build: {error}"));
    let realtime = client.realtime(Hub::Market);
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("event receiver must be available"));
    let generation = 1;
    realtime
        .inner
        .event_flow
        .start_generation(generation)
        .unwrap_or_else(|error| panic!("generation must start: {error}"));
    realtime
        .inner
        .publish(generation, RealtimeEvent::TransportGap)
        .unwrap_or_else(|error| panic!("gap must publish: {error}"));
    realtime
        .inner
        .event_flow
        .publish(
            &realtime.inner.event_tx,
            generation,
            RealtimeEvent::Disconnected,
        )
        .unwrap_or_else(|error| panic!("terminal event must be staged: {error}"));
    realtime.inner.event_flow.finish_generation(generation);

    assert!(matches!(
        realtime.connect().await,
        Err(RealtimeError::MissingAuthToken)
    ));
    assert_eq!(events.queued_event_count(), 2);
    assert_eq!(events.recv().await, Some(RealtimeEvent::TransportGap));
    assert_eq!(events.recv().await, Some(RealtimeEvent::Disconnected));
}

#[tokio::test]
async fn disabled_reconnect_does_not_spawn_a_watchdog() {
    let credentials = crate::Credentials::new("user", "key")
        .unwrap_or_else(|error| panic!("fixture credentials must be valid: {error}"));
    let client = crate::Client::builder(credentials)
        .build()
        .unwrap_or_else(|error| panic!("fixture client must build: {error}"));
    let realtime = client.realtime(Hub::Market);

    realtime.inner.start_watchdog();

    assert!(realtime.inner.watchdog_task.lock().is_none());
}

fn fixture_realtime_for_hub(hub: Hub) -> RealtimeClient {
    let credentials = crate::Credentials::new("user", "key")
        .unwrap_or_else(|error| panic!("fixture credentials must be valid: {error}"));
    let client = crate::Client::builder(credentials)
        .build()
        .unwrap_or_else(|error| panic!("fixture client must build: {error}"));
    client.realtime(hub)
}

#[tokio::test]
async fn market_replacement_notice_is_typed_and_ends_its_generation() {
    // The provider does not publish the notice argument shape, so every
    // representable argument list must classify by target alone.
    for arguments in ["[]", "[\"replaced\"]", "[{\"reason\":\"fixture\"}]", ""] {
        let realtime = fixture_realtime_for_hub(Hub::Market);
        let mut events = realtime
            .take_event_receiver()
            .unwrap_or_else(|| panic!("event receiver must be available"));
        install_connected_generation(&realtime.inner, 1);
        let arguments_field = if arguments.is_empty() {
            String::new()
        } else {
            format!(",\"arguments\":{arguments}")
        };
        let batch = format!(
            "{{\"type\":1,\"target\":\"GatewayTrade\",\"arguments\":[\"CON.F.US.MNQ.M26\",{{\"price\":1.25}}]}}\u{001e}{{\"type\":1,\"target\":\"GatewayMarketDataReplaced\"{arguments_field}}}\u{001e}"
        );
        assert_eq!(
            realtime
                .inner
                .process_text(1, &batch)
                .await
                .unwrap_or_else(|error| panic!("replacement batch must process: {error}")),
            ProcessOutcome::Close,
            "arguments {arguments:?} must end the replaced generation"
        );
        let first = events
            .recv()
            .await
            .unwrap_or_else(|| panic!("the leading quote must be retained"));
        assert!(
            matches!(first, RealtimeEvent::Invocation(_)),
            "records before the notice keep their place, got {first:?}"
        );
        assert_eq!(events.recv().await, Some(RealtimeEvent::MarketDataReplaced));
        assert!(matches!(
            events.events.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }
}

#[tokio::test]
async fn market_replacement_ends_the_connect_request_of_its_own_generation_only() {
    let realtime = fixture_realtime_for_hub(Hub::Market);
    let _events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("event receiver must be available"));
    install_connected_generation(&realtime.inner, 2);
    realtime
        .inner
        .reconnect_enabled
        .store(true, Ordering::Release);
    let notice = "{\"type\":1,\"target\":\"GatewayMarketDataReplaced\",\"arguments\":[]}";

    realtime
        .inner
        .process_record(1, notice)
        .unwrap_or_else(|error| panic!("a stale notice must process: {error}"));
    assert!(realtime.inner.reconnect_enabled.load(Ordering::Acquire));

    realtime
        .inner
        .process_record(2, notice)
        .unwrap_or_else(|error| panic!("the notice must process: {error}"));
    assert!(!realtime.inner.reconnect_enabled.load(Ordering::Acquire));
}

#[tokio::test]
async fn revocation_carries_the_providers_words_only_when_they_are_text() {
    for (arguments, expected) in [
        (
            ",\"arguments\":[\"synthetic words\"]",
            Some("synthetic words"),
        ),
        (",\"arguments\":[{\"reason\":\"synthetic\"}]", None),
        (",\"arguments\":[]", None),
        (",\"arguments\":\"synthetic\"", None),
        ("", None),
    ] {
        let realtime = fixture_realtime_for_hub(Hub::User);
        let mut events = realtime
            .take_event_receiver()
            .unwrap_or_else(|| panic!("event receiver must be available"));
        install_connected_generation(&realtime.inner, 1);
        let record = format!("{{\"type\":1,\"target\":\"GatewayLogout\"{arguments}}}");
        assert_eq!(
            realtime
                .inner
                .process_record(1, &record)
                .unwrap_or_else(|error| panic!("the notice must process: {error}")),
            ProcessOutcome::Close
        );
        assert_eq!(
            events.recv().await,
            Some(RealtimeEvent::SessionRevoked {
                reason: expected.map(str::to_owned)
            }),
            "arguments {arguments:?}"
        );
    }
}

#[tokio::test]
async fn session_revocation_notice_is_typed_on_both_hubs() {
    for hub in [Hub::User, Hub::Market] {
        let realtime = fixture_realtime_for_hub(hub);
        let mut events = realtime
            .take_event_receiver()
            .unwrap_or_else(|| panic!("event receiver must be available"));
        install_connected_generation(&realtime.inner, 1);
        assert_eq!(
            realtime
                .inner
                .process_text(
                    1,
                    "{\"type\":1,\"target\":\"GatewayLogout\",\"arguments\":[\"Multiple sessions detected (synthetic)\"]}\u{001e}",
                )
                .await
                .unwrap_or_else(|error| panic!("revocation notice must process: {error}")),
            ProcessOutcome::Close,
            "{hub:?} revocation must end its generation"
        );
        // Exactly the typed notice: in particular the user hub must not
        // turn a revocation into a malformed-record gap.
        assert_eq!(
            events.recv().await,
            Some(RealtimeEvent::SessionRevoked {
                reason: Some("Multiple sessions detected (synthetic)".to_owned())
            })
        );
        assert!(matches!(
            events.events.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }
}

#[tokio::test]
async fn replacement_notice_on_the_user_hub_is_not_reclassified() {
    let realtime = fixture_realtime_for_hub(Hub::User);
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("event receiver must be available"));
    install_connected_generation(&realtime.inner, 1);
    assert_eq!(
        realtime
            .inner
            .process_text(
                1,
                "{\"type\":1,\"target\":\"GatewayMarketDataReplaced\",\"arguments\":[\"notice\"]}\u{001e}",
            )
            .await
            .unwrap_or_else(|error| panic!("user-hub record must process: {error}")),
        ProcessOutcome::Continue
    );
    let event = events
        .recv()
        .await
        .unwrap_or_else(|| panic!("the generic invocation must be retained"));
    let RealtimeEvent::Invocation(invocation) = event else {
        panic!("an undocumented user-hub locus stays a generic invocation, got {event:?}");
    };
    assert_eq!(invocation.target(), "GatewayMarketDataReplaced");
}

#[tokio::test]
async fn subscribe_completion_code_four_reports_the_replaced_market_session() {
    async fn complete_next_invocation(
        realtime: &RealtimeClient,
        writer_rx: &mut mpsc::Receiver<Message>,
        generation: u64,
        result: Option<serde_json::Value>,
    ) -> String {
        let Some(Message::Text(frame)) = writer_rx.recv().await else {
            panic!("the invocation must reach the writer queue");
        };
        let payload: serde_json::Value =
            serde_json::from_str(frame.trim_end_matches(SIGNALR_TERMINATOR))
                .unwrap_or_else(|error| panic!("invocation frame must be JSON: {error}"));
        let invocation_id = payload
            .get("invocationId")
            .and_then(serde_json::Value::as_str)
            .unwrap_or_else(|| panic!("invocation must carry an id"))
            .to_owned();
        let target = payload
            .get("target")
            .and_then(serde_json::Value::as_str)
            .unwrap_or_else(|| panic!("invocation must carry a target"))
            .to_owned();
        let mut completion = json!({"type": 3, "invocationId": invocation_id});
        if let Some(result) = result {
            completion["result"] = result;
        }
        realtime
            .inner
            .process_record(generation, &completion.to_string())
            .unwrap_or_else(|error| panic!("completion must process: {error}"));
        target
    }

    let realtime = fixture_realtime_for_hub(Hub::Market);
    let mut writer_rx = install_paused_connected_generation(&realtime.inner, 1);
    let contract = ContractId::new("CON.F.US.MNQ.M26")
        .unwrap_or_else(|error| panic!("fixture contract must be valid: {error}"));

    let replaced_client = realtime.clone();
    let replaced_contract = contract.clone();
    let replaced = tokio::spawn(async move {
        replaced_client
            .subscribe_contract_quotes(&replaced_contract)
            .await
    });
    assert_eq!(
        complete_next_invocation(&realtime, &mut writer_rx, 1, Some(json!(4))).await,
        "SubscribeContractQuotes"
    );
    assert!(matches!(
        replaced
            .await
            .unwrap_or_else(|error| panic!("subscribe task must join: {error}")),
        Err(RealtimeError::MarketDataSessionReplaced { ref target })
            if target == "SubscribeContractQuotes"
    ));

    // Zero is the provider's accepted answer, and a target the client does
    // not own keeps its result uninterpreted.
    let accepted_client = realtime.clone();
    let accepted =
        tokio::spawn(async move { accepted_client.subscribe_contract_quotes(&contract).await });
    complete_next_invocation(&realtime, &mut writer_rx, 1, Some(json!(0))).await;
    accepted
        .await
        .unwrap_or_else(|error| panic!("subscribe task must join: {error}"))
        .unwrap_or_else(|error| panic!("a zero completion code must succeed: {error}"));

    let custom_client = realtime.clone();
    let custom = tokio::spawn(async move { custom_client.invoke("CustomTarget", &[]).await });
    complete_next_invocation(&realtime, &mut writer_rx, 1, Some(json!(4))).await;
    custom
        .await
        .unwrap_or_else(|error| panic!("invoke task must join: {error}"))
        .unwrap_or_else(|error| panic!("code 4 off a subscribe target must succeed: {error}"));
}

/// Starts one invocation and answers it with `record`, which may use `{id}`.
async fn answer_invocation(
    realtime: &RealtimeClient,
    writer_rx: &mut mpsc::Receiver<Message>,
    target: &'static str,
    record: &str,
) -> Result<(), RealtimeError> {
    let client = realtime.clone();
    let call = tokio::spawn(async move { client.invoke(target, &[]).await });
    let Some(Message::Text(frame)) = writer_rx.recv().await else {
        panic!("the invocation must reach the writer queue");
    };
    let payload: serde_json::Value =
        serde_json::from_str(frame.trim_end_matches(SIGNALR_TERMINATOR))
            .unwrap_or_else(|error| panic!("invocation frame must be JSON: {error}"));
    let id = payload["invocationId"]
        .as_str()
        .unwrap_or_else(|| panic!("invocation must carry an id"));
    if realtime
        .inner
        .process_record(1, &record.replace("{id}", id))
        .unwrap_or_else(|error| panic!("the record must process: {error}"))
        == ProcessOutcome::Close
    {
        realtime.inner.end_generation(1);
    }
    call.await
        .unwrap_or_else(|error| panic!("invoke task must join: {error}"))
}

#[tokio::test]
async fn a_nonzero_subscribe_result_is_a_refusal_on_either_hub() {
    for (hub, target, code) in [
        (Hub::Market, "SubscribeContractTrades", 1),
        (Hub::Market, "SubscribeContractMarketDepth", 2),
        (Hub::Market, "SubscribeContractQuotes", -1),
        (Hub::User, "SubscribeOrders", 1),
        // The replaced-session code is published for the market hub only.
        (Hub::User, "SubscribeAccounts", 4),
    ] {
        let realtime = fixture_realtime_for_hub(hub);
        let mut writer_rx = install_paused_connected_generation(&realtime.inner, 1);
        let record = format!("{{\"type\":3,\"invocationId\":\"{{id}}\",\"result\":{code}}}");
        let refused = answer_invocation(&realtime, &mut writer_rx, target, &record).await;
        assert!(
            matches!(
                &refused,
                Err(RealtimeError::SubscriptionRefused { target: named, code: stated })
                    if named == target && *stated == code
            ),
            "{target} {code}: {refused:?}"
        );
    }
}

#[tokio::test]
async fn the_replaced_code_alone_ends_the_connect_request_and_keeps_the_socket() {
    let realtime = fixture_realtime_for_hub(Hub::Market);
    let mut writer_rx = install_paused_connected_generation(&realtime.inner, 1);
    realtime
        .inner
        .reconnect_enabled
        .store(true, Ordering::Release);

    let replaced = answer_invocation(
        &realtime,
        &mut writer_rx,
        "SubscribeContractTrades",
        "{\"type\":3,\"invocationId\":\"{id}\",\"result\":4}",
    )
    .await;

    assert!(matches!(
        replaced,
        Err(RealtimeError::MarketDataSessionReplaced { .. })
    ));
    assert!(!realtime.inner.reconnect_enabled.load(Ordering::Acquire));
    assert!(realtime.is_connected());
}

/// Logs the fixture in, so its first provider session owns generation 1.
fn authenticate_generation_one(realtime: &RealtimeClient) -> TokenSession {
    assert!(
        realtime
            .inner
            .token
            .begin_authentication()
            .commit(secrecy::SecretString::from("synthetic-token"))
    );
    let session = realtime
        .inner
        .token
        .versioned_snapshot()
        .unwrap_or_else(|| panic!("fixture token must exist"))
        .session();
    *realtime.inner.generation_token_session.lock() = Some((1, session));
    session
}

const LOGOUT_RECORD: &str = "{\"type\":1,\"target\":\"GatewayLogout\",\"arguments\":[]}";

#[tokio::test]
async fn an_invocation_cut_off_by_a_revocation_says_so() {
    let realtime = fixture_realtime();
    let mut writer_rx = install_paused_connected_generation(&realtime.inner, 1);
    authenticate_generation_one(&realtime);
    assert!(matches!(
        answer_invocation(&realtime, &mut writer_rx, "SubscribeOrders", LOGOUT_RECORD).await,
        Err(RealtimeError::SessionRevoked)
    ));
}

#[tokio::test]
async fn an_invocation_after_the_writer_stopped_for_a_revocation_says_so() {
    let realtime = fixture_realtime();
    let writer_rx = install_paused_connected_generation(&realtime.inner, 1);
    let session = authenticate_generation_one(&realtime);
    drop(writer_rx);
    assert!(matches!(
        realtime.invoke("SubscribeOrders", &[]).await,
        Err(RealtimeError::SendClosed)
    ));
    realtime.inner.token.mark_realtime_session_revoked(session);
    assert!(matches!(
        realtime.invoke("SubscribeOrders", &[]).await,
        Err(RealtimeError::SessionRevoked)
    ));
}

#[tokio::test]
async fn a_notice_closes_admission_even_when_nobody_receives_the_event() {
    let revoked = fixture_realtime();
    install_connected_generation(&revoked.inner, 1);
    let session = authenticate_generation_one(&revoked);
    drop(revoked.take_event_receiver());
    assert!(matches!(
        revoked.inner.process_record(1, LOGOUT_RECORD),
        Err(RealtimeError::EventReceiverClosed)
    ));
    assert!(revoked.inner.token.realtime_session_revoked(session));
}

#[tokio::test]
async fn a_stale_revocation_never_fences_the_login_of_a_later_generation() {
    let realtime = fixture_realtime();
    install_connected_generation(&realtime.inner, 2);
    let session = authenticate_generation_one(&realtime);
    *realtime.inner.generation_token_session.lock() = Some((2, session));

    realtime
        .inner
        .process_record(1, LOGOUT_RECORD)
        .unwrap_or_else(|error| panic!("a stale notice must process: {error}"));

    assert!(!realtime.inner.token.realtime_session_revoked(session));
}

#[tokio::test]
async fn a_notice_buffered_behind_a_failed_writer_still_ends_recovery() {
    let realtime = fixture_realtime_for_hub(Hub::Market);
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("event receiver must be available"));
    install_connected_generation(&realtime.inner, 1);
    realtime
        .inner
        .reconnect_enabled
        .store(true, Ordering::Release);
    let frames = futures_util::stream::iter([
        Ok(Message::Text("{broken}\u{001e}".into())),
        Ok(Message::Text(
            "{\"type\":1,\"target\":\"GatewayMarketDataReplaced\",\"arguments\":[]}\u{001e}".into(),
        )),
    ]);
    // Ready for its first poll, then cancelled as a failing writer does.
    let (start, cancellation) = (CancellationToken::new(), CancellationToken::new());
    start.cancel();
    let reader = super::socket::run_reader(
        Arc::downgrade(&realtime.inner),
        1,
        CancelOnFirstPoll(frames, cancellation.clone()),
        None,
        cancellation,
        start,
    );

    reader
        .await
        .unwrap_or_else(|error| panic!("the reader must finish: {error}"));

    assert!(!realtime.inner.reconnect_enabled.load(Ordering::Acquire));
    assert_eq!(events.recv().await, Some(RealtimeEvent::MarketDataReplaced));
}

/// Cancels the reader as it takes its first frame.
struct CancelOnFirstPoll<S>(S, CancellationToken);

impl<S: futures_util::Stream + Unpin> futures_util::Stream for CancelOnFirstPoll<S> {
    type Item = S::Item;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<S::Item>> {
        self.1.cancel();
        std::pin::Pin::new(&mut self.0).poll_next(context)
    }
}

#[test]
fn dropping_ready_client_outside_a_runtime_joins_on_its_original_runtime() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap_or_else(|error| panic!("fixture runtime: {error}"));
    let (realtime, mut events) = runtime.block_on(async {
        let realtime = fixture_realtime();
        install_connected_generation(&realtime.inner, 1);
        let events = realtime
            .take_event_receiver()
            .unwrap_or_else(|| panic!("receiver"));
        (realtime, events)
    });
    // Ordinary caller thread: no ambient Tokio context exists here.
    drop(realtime);
    runtime.block_on(async {
        tokio::time::pause();
        assert_eq!(events.recv().await, Some(RealtimeEvent::Disconnected));
        assert_eq!(events.recv().await, None);
    });
}
