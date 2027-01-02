// SPDX-FileCopyrightText: 2026 Kevin Monaghan
// SPDX-License-Identifier: MIT-0

//! Unit tests for recognizing a connection that ends straight after its handshake.

use std::time::Duration;

use futures_util::{StreamExt as _, stream};
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::{Error as TungsteniteError, Message};

use super::early_close::{EarlyClose, SETTLING_TIME, settle};
use super::error::RealtimeError;

const PING: &str = "{\"type\":6}\u{1e}";
const ANSWER: &str = "{\"type\":3,\"invocationId\":\"1\",\"result\":1}\u{1e}";
const CLOSE: &str = "{\"type\":7}\u{1e}";
const ROW: &str = "{\"type\":1,\"target\":\"GatewayUserOrder\",\"arguments\":[]}\u{1e}";

/// Settles a connection that delivers `messages` and then stays silent.
async fn settle_then_silent(
    messages: Vec<Result<Message, TungsteniteError>>,
    handshake_tail: Option<&str>,
) -> Result<Option<Message>, RealtimeError> {
    let mut hub = stream::iter(messages).chain(stream::pending());
    settle(&mut hub, handshake_tail).await
}

#[tokio::test(start_paused = true)]
async fn a_connection_that_sends_only_keepalives_settles_after_two_seconds() {
    let started = Instant::now();
    let settled = settle_then_silent(
        vec![
            Ok(Message::Text(PING.into())),
            Ok(Message::Ping(Vec::new().into())),
            Ok(Message::Text(ANSWER.into())),
        ],
        Some(PING),
    )
    .await;
    assert!(matches!(settled, Ok(None)));
    assert_eq!(started.elapsed(), Duration::from_secs(2));
}

#[tokio::test(start_paused = true)]
async fn every_way_a_hub_closes_is_recognized() {
    let ping_then_close = format!("{PING}{CLOSE}");
    for (messages, handshake_tail) in [
        (vec![Ok(Message::Text(CLOSE.into()))], None),
        (vec![Ok(Message::Text(ping_then_close.into()))], None),
        (vec![Ok(Message::Binary(CLOSE.into()))], None),
        (vec![Ok(Message::Close(None))], None),
        (Vec::new(), Some(CLOSE)),
    ] {
        let case = format!("{messages:?} after {handshake_tail:?}");
        assert!(
            matches!(
                settle_then_silent(messages, handshake_tail).await,
                Err(RealtimeError::ClosedAfterHandshake)
            ),
            "{case}"
        );
    }
    assert!(matches!(
        settle(&mut stream::empty(), None).await,
        Err(RealtimeError::ClosedAfterHandshake)
    ));
}

#[tokio::test(start_paused = true)]
async fn a_socket_that_fails_without_a_close_stays_a_transport_failure() {
    assert!(matches!(
        settle_then_silent(vec![Err(TungsteniteError::ConnectionClosed)], None).await,
        Err(RealtimeError::Transport)
    ));
}

#[tokio::test(start_paused = true)]
async fn data_ends_the_wait_at_once_and_reaches_the_reader() {
    let started = Instant::now();
    let logout_then_close = Message::Text(format!("{ROW}{CLOSE}").into());
    for message in [
        Message::Text(ROW.into()),
        logout_then_close,
        Message::Text("not a record".into()),
        Message::Binary(vec![0xff].into()),
    ] {
        let settled = settle_then_silent(vec![Ok(message.clone())], None).await;
        assert!(
            matches!(&settled, Ok(Some(received)) if *received == message),
            "{message:?}"
        );
    }
    // A tail is already in the caller's hands.
    assert!(matches!(
        settle_then_silent(Vec::new(), Some(ROW)).await,
        Ok(None)
    ));
    assert_eq!(started.elapsed(), Duration::ZERO);
}

#[tokio::test(start_paused = true)]
async fn only_a_connection_that_ends_within_two_seconds_is_suspected() {
    let mut early_close = EarlyClose::default();
    early_close.connection_ready(1);
    tokio::time::advance(SETTLING_TIME).await;
    early_close.connection_ended(1);
    assert!(!early_close.is_suspected());

    early_close.connection_ready(2);
    tokio::time::advance(Duration::from_millis(1_999)).await;
    // The end of an older connection says nothing about this one.
    early_close.connection_ended(1);
    assert!(!early_close.is_suspected());
    early_close.connection_ended(2);
    assert!(early_close.is_suspected());

    early_close.connection_settled();
    assert!(!early_close.is_suspected());
}

#[tokio::test(start_paused = true)]
async fn a_hub_that_sent_data_of_its_own_did_not_close_straight_away() {
    // Neither a keepalive, an answer to the client's own call nor the close
    // itself shows that the hub serves this connection.
    for (frame, suspected) in [
        (PING, true),
        (ANSWER, true),
        (CLOSE, true),
        (ROW, false),
        (&format!("{PING}{ROW}{CLOSE}"), false),
    ] {
        let mut early_close = EarlyClose::default();
        early_close.connection_ready(2);
        early_close.frame_received(1, ROW);
        early_close.frame_received(2, frame);
        early_close.connection_ended(2);
        assert_eq!(early_close.is_suspected(), suspected, "{frame}");
    }
}
