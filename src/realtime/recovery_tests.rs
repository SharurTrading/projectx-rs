// SPDX-FileCopyrightText: 2026 Kevin Monaghan
// SPDX-License-Identifier: MIT-0

//! Unit tests for background recovery while no usable bearer token is available.

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use futures_util::{SinkExt as _, StreamExt as _};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::{TcpListener, TcpStream},
    sync::oneshot,
};
use tokio_tungstenite::{
    WebSocketStream, accept_async,
    tungstenite::{
        Message,
        protocol::{CloseFrame, frame::coding::CloseCode},
    },
};
use tracing::{Dispatch, Event, Level, Metadata, Subscriber, span, subscriber::DefaultGuard};

use super::RealtimeClient;
use super::error::RealtimeError;
use super::event::{Hub, RealtimeEvent};
use super::event_flow::RealtimeEventReceiver;

/// Counts the warnings this crate logs on the current thread.
#[derive(Clone, Default)]
struct WarningCounter(Arc<AtomicUsize>);

impl WarningCounter {
    fn count(&self) -> usize {
        self.0.load(Ordering::Acquire)
    }
}

impl Subscriber for WarningCounter {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        *metadata.level() == Level::WARN && metadata.target().starts_with("projectx_client")
    }

    fn new_span(&self, _span: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }

    fn record(&self, _span: &span::Id, _values: &span::Record<'_>) {}

    fn record_follows_from(&self, _span: &span::Id, _follows: &span::Id) {}

    fn event(&self, _event: &Event<'_>) {
        self.0.fetch_add(1, Ordering::AcqRel);
    }

    fn enter(&self, _span: &span::Id) {}

    fn exit(&self, _span: &span::Id) {}
}

/// Counts this thread's warnings until the returned guards drop.
///
/// `tracing` caches for the whole process whether a log line is enabled. While
/// one dispatcher exists it asks only the thread that reaches the line first,
/// so a concurrent test without a subscriber could disable it here. A second
/// dispatcher makes it ask every subscriber.
fn count_warnings() -> (WarningCounter, (DefaultGuard, Dispatch)) {
    let warnings = WarningCounter::default();
    let guard = tracing::subscriber::set_default(warnings.clone());
    let second = Dispatch::new(WarningCounter::default());
    (warnings, (guard, second))
}

/// Builds a hub on loopback. While nothing serves the listener a connection is
/// accepted and never answered, so an attempt ends at its connect deadline.
async fn loopback_realtime(hub: Hub) -> (RealtimeClient, TcpListener) {
    let (client, listener) = loopback_client().await;
    (client.realtime(hub), listener)
}

async fn loopback_client() -> (crate::Client, TcpListener) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|error| panic!("fixture listener must bind: {error}"));
    let address = listener
        .local_addr()
        .unwrap_or_else(|error| panic!("fixture listener must have an address: {error}"));
    let base = format!("http://{address}");
    let credentials = crate::Credentials::new("user", "key")
        .unwrap_or_else(|error| panic!("fixture credentials must be valid: {error}"));
    let endpoints = crate::Endpoints::custom(&base, &base)
        .unwrap_or_else(|error| panic!("fixture endpoints must be valid: {error}"));
    let client = crate::Client::builder(credentials)
        .endpoints(endpoints)
        .build()
        .unwrap_or_else(|error| panic!("fixture client must build: {error}"));
    (client, listener)
}

/// How the fixture hub answers one connection.
enum Reply {
    /// Answers the upgrade with this status.
    Status(&'static str),
    /// Reports the upgrade, then answers 401 once told to.
    RefuseWhenTold {
        arrived: oneshot::Sender<()>,
        answer: oneshot::Receiver<()>,
    },
    /// Completes the handshake, then holds the socket until told to close it.
    HoldUntil(oneshot::Receiver<()>),
    /// Completes the handshake, sends these frames and closes, as the User Hub
    /// did for a made-up token.
    CloseAfter(&'static [&'static str]),
    /// Sends a close record together with the handshake response, then holds
    /// the socket.
    CloseInHandshake(oneshot::Receiver<()>),
    /// Completes the handshake, then drops the connection without a close.
    DropAfterHandshake,
}

/// The close record the User Hub sent: it gives no reason.
const CLOSE_RECORD: &[&str] = &["{\"type\":7}\u{1e}"];

/// Answers one connection per reply and counts the connections it accepts,
/// including any that arrive after the last reply.
fn serve_hub(listener: TcpListener, replies: Vec<Reply>) -> Arc<AtomicUsize> {
    let requests = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&requests);
    tokio::spawn(async move {
        let mut replies = replies.into_iter();
        loop {
            let (stream, _) = listener
                .accept()
                .await
                .unwrap_or_else(|error| panic!("fixture hub must accept: {error}"));
            counter.fetch_add(1, Ordering::AcqRel);
            match replies.next() {
                Some(Reply::Status(status)) => {
                    answer_upgrade(read_upgrade(stream).await, status).await;
                }
                Some(Reply::RefuseWhenTold { arrived, answer }) => {
                    let stream = read_upgrade(stream).await;
                    arrived
                        .send(())
                        .unwrap_or_else(|()| panic!("fixture arrival must send"));
                    answer
                        .await
                        .unwrap_or_else(|error| panic!("fixture go-ahead must arrive: {error}"));
                    answer_upgrade(stream, "401 Unauthorized").await;
                }
                Some(Reply::HoldUntil(end)) => hold_hub(stream, HANDSHAKE_RESPONSE, end).await,
                Some(Reply::CloseInHandshake(end)) => {
                    hold_hub(stream, "{}\u{1e}{\"type\":7}\u{1e}", end).await;
                }
                Some(Reply::DropAfterHandshake) => {
                    drop(accept_hub(stream, HANDSHAKE_RESPONSE).await);
                }
                Some(Reply::CloseAfter(frames)) => close_hub(stream, frames).await,
                None => {}
            }
        }
    });
    requests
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
    stream
}

async fn answer_upgrade(mut stream: TcpStream, status: &str) {
    let answer = format!("HTTP/1.1 {status}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n");
    stream
        .write_all(answer.as_bytes())
        .await
        .unwrap_or_else(|error| panic!("fixture refusal must write: {error}"));
}

const HANDSHAKE_RESPONSE: &str = "{}\u{1e}";

async fn accept_hub(stream: TcpStream, response: &'static str) -> WebSocketStream<TcpStream> {
    let mut socket = accept_async(stream)
        .await
        .unwrap_or_else(|error| panic!("fixture hub must upgrade: {error}"));
    assert!(matches!(socket.next().await, Some(Ok(Message::Text(_)))));
    socket
        .send(Message::Text(response.into()))
        .await
        .unwrap_or_else(|error| panic!("fixture handshake must send: {error}"));
    socket
}

async fn hold_hub(stream: TcpStream, response: &'static str, end: oneshot::Receiver<()>) {
    let mut socket = accept_hub(stream, response).await;
    // A dropped sender ends the hold as well.
    let _ = end.await;
    let _ = socket.close(None).await;
}

async fn close_hub(stream: TcpStream, frames: &[&'static str]) {
    let mut socket = accept_hub(stream, HANDSHAKE_RESPONSE).await;
    for frame in frames {
        socket
            .send(Message::Text((*frame).into()))
            .await
            .unwrap_or_else(|error| panic!("fixture record must send: {error}"));
    }
    let _ = socket
        .close(Some(CloseFrame {
            code: CloseCode::Normal,
            reason: "".into(),
        }))
        .await;
}

/// Waits for the next event, so a missing one fails the test instead of hanging it.
async fn next_event(events: &mut RealtimeEventReceiver) -> Option<RealtimeEvent> {
    tokio::time::timeout(Duration::from_secs(5), events.recv())
        .await
        .unwrap_or_else(|_| panic!("an event must arrive"))
}

fn rotate_token(realtime: &RealtimeClient, token: &str) {
    let store = &realtime.inner.token;
    let basis = store
        .versioned_snapshot()
        .unwrap_or_else(|| panic!("fixture token must exist"));
    store.rotate_if_current(&basis, secrecy::SecretString::from(token));
}

fn install_token(realtime: &RealtimeClient, token: &str) {
    assert!(
        realtime
            .inner
            .token
            .begin_authentication()
            .commit(secrecy::SecretString::from(token))
    );
}

#[tokio::test(start_paused = true)]
async fn recovery_without_a_token_warns_once_and_resumes_after_authentication() {
    let (warnings, _guards) = count_warnings();
    let (realtime, _listener) = loopback_realtime(Hub::User).await;
    let inner = &realtime.inner;
    inner.reconnect_enabled.store(true, Ordering::Release);
    inner.start_watchdog();

    // Several five-second watchdog intervals pass with no token.
    tokio::time::sleep(Duration::from_secs(21)).await;
    assert_eq!(inner.generation.load(Ordering::Acquire), 0);
    assert_eq!(warnings.count(), 1);
    assert!(inner.reconnect_enabled.load(Ordering::Acquire));

    // A login in flight is not yet a token.
    let login = inner.token.begin_authentication();
    tokio::time::sleep(Duration::from_secs(20)).await;
    assert_eq!(inner.generation.load(Ordering::Acquire), 0);
    assert_eq!(warnings.count(), 1);

    assert!(login.commit(secrecy::SecretString::from("synthetic-token")));
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(inner.generation.load(Ordering::Acquire), 1);
    // A genuine failure is still reported.
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert_eq!(warnings.count(), 2);

    // Losing the next session is a new outage. The second attempt is already
    // in flight and fails on its own; then the outage is reported once.
    let lost = inner
        .token
        .versioned_snapshot()
        .unwrap_or_else(|| panic!("fixture token must exist"));
    inner.token.invalidate_if_current(&lost);
    assert_eq!(inner.generation.load(Ordering::Acquire), 2);
    tokio::time::sleep(Duration::from_secs(31)).await;
    assert_eq!(inner.generation.load(Ordering::Acquire), 2);
    assert_eq!(warnings.count(), 4);
}

#[tokio::test(start_paused = true)]
async fn recovery_without_a_token_still_ends_when_nobody_receives_events() {
    let (realtime, _listener) = loopback_realtime(Hub::User).await;
    let inner = &realtime.inner;
    inner.reconnect_enabled.store(true, Ordering::Release);
    inner.start_watchdog();

    drop(realtime.take_event_receiver());
    tokio::time::sleep(Duration::from_secs(6)).await;

    assert!(!inner.reconnect_enabled.load(Ordering::Acquire));
    assert!(inner.watchdog_task.lock().is_none());
    assert_eq!(inner.generation.load(Ordering::Acquire), 0);
}

// These drive the watchdog's ticks directly, so real loopback traffic never
// races a simulated clock.
#[tokio::test]
async fn recovery_presents_a_refused_token_less_and_less_often() {
    let (warnings, _guards) = count_warnings();
    let (realtime, listener) = loopback_realtime(Hub::Market).await;
    let requests = serve_hub(
        listener,
        std::iter::repeat_with(|| Reply::Status("401 Unauthorized"))
            .take(9)
            .collect(),
    );
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("event receiver must be available once"));
    let inner = &realtime.inner;
    inner.reconnect_enabled.store(true, Ordering::Release);
    install_token(&realtime, "refused-token");
    assert!(matches!(
        realtime.session(),
        Err(RealtimeError::NotConnected)
    ));
    let mut awaiting_token = false;

    let mut attempted = Vec::new();
    for tick in 1..=40 {
        let before = requests.load(Ordering::Acquire);
        inner.watchdog_tick(&mut awaiting_token).await;
        if requests.load(Ordering::Acquire) != before {
            attempted.push(tick);
        }
    }
    // A tick is five seconds, so the waits are 5, 10, 20, 40, 60 and 60.
    assert_eq!(attempted, [1, 2, 4, 8, 16, 28, 40]);
    assert_eq!(warnings.count(), attempted.len());
    // The caller is told once, and every call that needs a socket says why.
    assert_eq!(
        next_event(&mut events).await,
        Some(RealtimeEvent::AuthTokenRefused)
    );
    assert_eq!(events.queued_event_count(), 0);
    assert!(matches!(
        realtime.session(),
        Err(RealtimeError::AuthTokenRefused)
    ));
    assert!(matches!(
        realtime.invoke("SubscribeAccounts", &[]).await,
        Err(RealtimeError::AuthTokenRefused)
    ));
    // The real-time layer never writes the token, and recovery stays armed.
    assert!(inner.token.is_authenticated());
    assert!(inner.reconnect_enabled.load(Ordering::Acquire));

    // A validation rotation is another token: it is tried on the next tick,
    // its refusal is reported, and its waits start again from the shortest.
    rotate_token(&realtime, "rotated-token");
    for _ in 0..2 {
        inner.watchdog_tick(&mut awaiting_token).await;
    }
    assert_eq!(requests.load(Ordering::Acquire), attempted.len() + 2);
    assert_eq!(
        next_event(&mut events).await,
        Some(RealtimeEvent::AuthTokenRefused)
    );
    assert_eq!(events.queued_event_count(), 0);
}

#[tokio::test]
async fn recovery_reconnects_by_itself_when_the_refusal_was_temporary() {
    let (realtime, listener) = loopback_realtime(Hub::Market).await;
    let (end_tx, end_rx) = oneshot::channel();
    let (_held_tx, held_rx) = oneshot::channel();
    let requests = serve_hub(
        listener,
        vec![
            Reply::Status("401 Unauthorized"),
            Reply::HoldUntil(end_rx),
            Reply::Status("401 Unauthorized"),
            Reply::HoldUntil(held_rx),
        ],
    );
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("event receiver must be available once"));
    let inner = &realtime.inner;
    inner.reconnect_enabled.store(true, Ordering::Release);
    install_token(&realtime, "briefly-refused-token");
    let mut awaiting_token = false;

    // Nobody logs in or calls `connect`.
    for _ in 0..2 {
        inner.watchdog_tick(&mut awaiting_token).await;
    }
    assert_eq!(
        next_event(&mut events).await,
        Some(RealtimeEvent::AuthTokenRefused)
    );
    assert_eq!(
        next_event(&mut events).await,
        Some(RealtimeEvent::Reconnected)
    );

    // Accepting the token ended that refusal, so the next one is reported
    // again and is retried as soon as the first was.
    end_tx
        .send(())
        .unwrap_or_else(|()| panic!("fixture end signal must send"));
    assert_eq!(
        next_event(&mut events).await,
        Some(RealtimeEvent::Disconnected)
    );
    for _ in 0..2 {
        inner.watchdog_tick(&mut awaiting_token).await;
    }
    assert_eq!(
        next_event(&mut events).await,
        Some(RealtimeEvent::AuthTokenRefused)
    );
    assert_eq!(
        next_event(&mut events).await,
        Some(RealtimeEvent::Reconnected)
    );
    assert_eq!(requests.load(Ordering::Acquire), 4);
}

#[tokio::test]
async fn a_refused_connect_does_not_lengthen_the_wait_of_recovery() {
    let (realtime, listener) = loopback_realtime(Hub::Market).await;
    let requests = serve_hub(
        listener,
        std::iter::repeat_with(|| Reply::Status("401 Unauthorized"))
            .take(7)
            .collect(),
    );
    let inner = &realtime.inner;
    inner.reconnect_enabled.store(true, Ordering::Release);
    install_token(&realtime, "refused-token");
    let mut awaiting_token = false;

    inner.watchdog_tick(&mut awaiting_token).await;
    for _ in 0..4 {
        assert!(matches!(
            realtime.connect().await,
            Err(RealtimeError::AuthTokenRefused)
        ));
    }
    assert_eq!(requests.load(Ordering::Acquire), 5);
    // The waits are still one tick, then two.
    for expected in [6, 6, 7] {
        inner.watchdog_tick(&mut awaiting_token).await;
        assert_eq!(requests.load(Ordering::Acquire), expected);
    }
}

#[tokio::test]
async fn recovery_waiting_out_a_refusal_still_ends_when_nobody_receives_events() {
    let (realtime, listener) = loopback_realtime(Hub::Market).await;
    let requests = serve_hub(
        listener,
        std::iter::repeat_with(|| Reply::Status("401 Unauthorized"))
            .take(3)
            .collect(),
    );
    let events = realtime.take_event_receiver();
    let inner = &realtime.inner;
    inner.reconnect_enabled.store(true, Ordering::Release);
    install_token(&realtime, "refused-token");
    let mut awaiting_token = false;
    for _ in 0..4 {
        inner.watchdog_tick(&mut awaiting_token).await;
    }
    assert_eq!(requests.load(Ordering::Acquire), 3);

    // The next three ticks would be sat out.
    drop(events);
    inner.watchdog_tick(&mut awaiting_token).await;

    assert!(!inner.reconnect_enabled.load(Ordering::Acquire));
    assert_eq!(requests.load(Ordering::Acquire), 3);
}

#[tokio::test]
async fn recovery_still_retries_every_other_failure_on_each_tick() {
    let (warnings, _guards) = count_warnings();
    let (realtime, listener) = loopback_realtime(Hub::Market).await;
    let refusals = [
        "403 Forbidden",
        "429 Too Many Requests",
        "503 Service Unavailable",
    ];
    let requests = serve_hub(
        listener,
        refusals
            .iter()
            .flat_map(|status| [Reply::Status(status), Reply::Status(status)])
            .collect(),
    );
    let events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("event receiver must be available once"));
    let inner = &realtime.inner;
    inner.reconnect_enabled.store(true, Ordering::Release);
    install_token(&realtime, "synthetic-token");

    let mut awaiting_token = false;
    for _ in 0..6 {
        inner.watchdog_tick(&mut awaiting_token).await;
    }
    assert_eq!(requests.load(Ordering::Acquire), 6);
    assert_eq!(warnings.count(), 6);
    assert_eq!(events.queued_event_count(), 0);
    assert!(matches!(
        realtime.session(),
        Err(RealtimeError::NotConnected)
    ));
}

#[tokio::test]
async fn a_token_rotated_while_its_predecessor_is_refused_is_still_tried() {
    let (realtime, listener) = loopback_realtime(Hub::Market).await;
    let (arrived_tx, arrived_rx) = oneshot::channel();
    let (answer_tx, answer_rx) = oneshot::channel();
    let (_held_tx, held_rx) = oneshot::channel();
    let requests = serve_hub(
        listener,
        vec![
            Reply::RefuseWhenTold {
                arrived: arrived_tx,
                answer: answer_rx,
            },
            Reply::HoldUntil(held_rx),
        ],
    );
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("event receiver must be available once"));
    let inner = &realtime.inner;
    inner.reconnect_enabled.store(true, Ordering::Release);
    install_token(&realtime, "expiring-token");
    let mut awaiting_token = false;

    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(inner.watchdog_tick(&mut awaiting_token), async {
            arrived_rx
                .await
                .unwrap_or_else(|error| panic!("the upgrade must arrive: {error}"));
            rotate_token(&realtime, "rotated-token");
            answer_tx
                .send(())
                .unwrap_or_else(|()| panic!("fixture go-ahead must send"));
        })
    })
    .await
    .unwrap_or_else(|_| panic!("the refused attempt must finish"));
    assert!(!realtime.is_connected());
    // The refused token is no longer the current one, so there is nothing for
    // the caller to do about it.
    assert_eq!(events.queued_event_count(), 0);

    inner.watchdog_tick(&mut awaiting_token).await;
    assert_eq!(
        next_event(&mut events).await,
        Some(RealtimeEvent::Reconnected)
    );
    assert_eq!(requests.load(Ordering::Acquire), 2);
}

#[tokio::test]
async fn a_caller_can_connect_as_soon_as_it_learns_of_the_refusal() {
    let (realtime, _listener) = loopback_realtime(Hub::Market).await;
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("event receiver must be available once"));
    let inner = &realtime.inner;
    inner.reconnect_enabled.store(true, Ordering::Release);
    let refused = inner
        .begin_connect(true)
        .unwrap_or_else(|error| panic!("recovery must claim a generation: {error}"));
    inner
        .publish_failed_attempt(refused.generation, RealtimeEvent::AuthTokenRefused)
        .unwrap_or_else(|error| panic!("the refusal must be published: {error}"));
    assert_eq!(
        next_event(&mut events).await,
        Some(RealtimeEvent::AuthTokenRefused)
    );

    // The refused attempt has not returned yet.
    let explicit = inner
        .begin_connect(false)
        .unwrap_or_else(|error| panic!("the hub must be free to connect: {error}"));
    drop(refused);
    assert!(!explicit.cancellation.is_cancelled());
    assert!(matches!(
        inner.begin_connect(false),
        Err(RealtimeError::AlreadyConnected)
    ));
}

#[tokio::test]
async fn a_refusal_is_not_reported_after_a_disconnect_has_begun() {
    let (realtime, _listener) = loopback_realtime(Hub::Market).await;
    let events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("event receiver must be available once"));
    let inner = &realtime.inner;
    inner.reconnect_enabled.store(true, Ordering::Release);
    let claim = inner
        .begin_connect(true)
        .unwrap_or_else(|error| panic!("recovery must claim a generation: {error}"));

    let _closing = inner.begin_disconnect();

    assert!(matches!(
        inner.publish_failed_attempt(claim.generation, RealtimeEvent::AuthTokenRefused),
        Err(RealtimeError::ConnectionCancelled)
    ));
    assert_eq!(events.queued_event_count(), 0);
}

#[tokio::test]
async fn one_hub_refusing_the_token_does_not_stop_the_other() {
    let (client, listener) = loopback_client().await;
    let (_held_tx, held_rx) = oneshot::channel();
    let _requests = serve_hub(
        listener,
        vec![Reply::Status("401 Unauthorized"), Reply::HoldUntil(held_rx)],
    );
    let market = client.realtime(Hub::Market);
    let user = client.realtime(Hub::User);
    install_token(&market, "shared-token");
    for realtime in [&market, &user] {
        realtime
            .inner
            .reconnect_enabled
            .store(true, Ordering::Release);
        realtime.inner.watchdog_tick(&mut false).await;
    }

    assert!(matches!(
        market.session(),
        Err(RealtimeError::AuthTokenRefused)
    ));
    assert!(user.is_connected());
}

#[tokio::test]
async fn an_explicit_connect_asks_again_and_lifts_the_refusal() {
    let (realtime, listener) = loopback_realtime(Hub::Market).await;
    let (end_tx, end_rx) = oneshot::channel();
    let (_held_tx, held_rx) = oneshot::channel();
    let requests = serve_hub(
        listener,
        vec![
            Reply::Status("401 Unauthorized"),
            Reply::Status("401 Unauthorized"),
            Reply::Status("503 Service Unavailable"),
            Reply::HoldUntil(end_rx),
            Reply::HoldUntil(held_rx),
        ],
    );
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("event receiver must be available once"));
    install_token(&realtime, "briefly-refused-token");
    let mut awaiting_token = false;

    assert!(matches!(
        realtime.connect().await,
        Err(RealtimeError::AuthTokenRefused)
    ));
    // Recovery tries once more, then waits out the next tick.
    for _ in 0..2 {
        realtime.inner.watchdog_tick(&mut awaiting_token).await;
    }
    assert_eq!(requests.load(Ordering::Acquire), 2);

    // `connect` does not wait. An answer that says nothing about the token
    // leaves the refusal standing.
    assert!(matches!(
        realtime.connect().await,
        Err(RealtimeError::Transport)
    ));
    assert_eq!(requests.load(Ordering::Acquire), 3);
    assert!(matches!(
        realtime.session(),
        Err(RealtimeError::AuthTokenRefused)
    ));

    realtime
        .connect()
        .await
        .unwrap_or_else(|error| panic!("the hub accepts the token now: {error}"));
    // `connect` already told the caller of the refusal, so recovery did not
    // repeat it: `Connected` is the first event.
    assert_eq!(
        next_event(&mut events).await,
        Some(RealtimeEvent::Connected)
    );
    // A healthy connection ends the outage, so the next one is logged again.
    realtime.inner.watchdog_tick(&mut awaiting_token).await;
    assert!(!awaiting_token);
    end_tx
        .send(())
        .unwrap_or_else(|()| panic!("fixture end signal must send"));
    assert_eq!(
        next_event(&mut events).await,
        Some(RealtimeEvent::Disconnected)
    );

    // The accepted token is usable for recovery again.
    realtime.inner.watchdog_tick(&mut awaiting_token).await;
    assert_eq!(
        next_event(&mut events).await,
        Some(RealtimeEvent::Reconnected)
    );
    assert_eq!(requests.load(Ordering::Acquire), 5);
}

/// Connects to a hub that closes straight away, then leaves the watchdog's
/// ticks to the test.
async fn connect_and_be_closed(realtime: &RealtimeClient, events: &mut RealtimeEventReceiver) {
    realtime
        .connect()
        .await
        .unwrap_or_else(|error| panic!("the hub accepts the connection: {error}"));
    realtime.inner.stop_watchdog();
    for expected in [RealtimeEvent::Connected, RealtimeEvent::Disconnected] {
        assert_eq!(next_event(events).await, Some(expected));
    }
}

#[tokio::test]
async fn a_hub_that_keeps_closing_is_reported_once_and_recovers_by_itself() {
    let (warnings, _guards) = count_warnings();
    let (realtime, listener) = loopback_realtime(Hub::User).await;
    let (_held_tx, held_rx) = oneshot::channel();
    let requests = serve_hub(
        listener,
        std::iter::repeat_with(|| Reply::CloseAfter(CLOSE_RECORD))
            .take(13)
            .chain([Reply::HoldUntil(held_rx)])
            .collect(),
    );
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("event receiver must be available once"));
    install_token(&realtime, "synthetic-token");
    connect_and_be_closed(&realtime, &mut events).await;
    let inner = &realtime.inner;
    let mut awaiting_token = false;

    for _ in 0..12 {
        inner.watchdog_tick(&mut awaiting_token).await;
    }
    // Nobody knows why the hub closes, so recovery does not slow down.
    assert_eq!(requests.load(Ordering::Acquire), 13);
    assert_eq!(warnings.count(), 12);
    // No attempt was announced as a connection, and the caller is told once.
    assert_eq!(
        next_event(&mut events).await,
        Some(RealtimeEvent::ClosedAfterHandshake)
    );
    assert_eq!(events.queued_event_count(), 0);
    // Nothing blames the token.
    assert!(matches!(
        realtime.session(),
        Err(RealtimeError::NotConnected)
    ));
    assert!(inner.token.is_authenticated());
    assert!(inner.reconnect_enabled.load(Ordering::Acquire));

    // The hub works again. Nobody logs in or calls `connect`.
    inner.watchdog_tick(&mut awaiting_token).await;
    assert_eq!(
        next_event(&mut events).await,
        Some(RealtimeEvent::Reconnected)
    );
    assert!(realtime.is_connected());
    assert_eq!(requests.load(Ordering::Acquire), 14);
}

#[tokio::test]
async fn a_connection_that_lasts_ends_the_episode() {
    let (realtime, listener) = loopback_realtime(Hub::User).await;
    let (end_tx, end_rx) = oneshot::channel();
    let _requests = serve_hub(
        listener,
        vec![
            Reply::CloseAfter(CLOSE_RECORD),
            Reply::CloseAfter(CLOSE_RECORD),
            Reply::HoldUntil(end_rx),
            Reply::CloseAfter(CLOSE_RECORD),
            Reply::CloseAfter(CLOSE_RECORD),
        ],
    );
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("event receiver must be available once"));
    install_token(&realtime, "synthetic-token");
    connect_and_be_closed(&realtime, &mut events).await;
    let inner = &realtime.inner;
    let mut awaiting_token = false;
    for _ in 0..2 {
        inner.watchdog_tick(&mut awaiting_token).await;
    }
    for expected in [
        RealtimeEvent::ClosedAfterHandshake,
        RealtimeEvent::Reconnected,
    ] {
        assert_eq!(next_event(&mut events).await, Some(expected));
    }
    end_tx
        .send(())
        .unwrap_or_else(|()| panic!("fixture end signal must send"));
    assert_eq!(
        next_event(&mut events).await,
        Some(RealtimeEvent::Disconnected)
    );

    // That connection had lasted before it was announced, so the next one is
    // announced at once. When it ends early, all of this starts again.
    inner.watchdog_tick(&mut awaiting_token).await;
    for expected in [RealtimeEvent::Reconnected, RealtimeEvent::Disconnected] {
        assert_eq!(next_event(&mut events).await, Some(expected));
    }
    inner.watchdog_tick(&mut awaiting_token).await;
    assert_eq!(
        next_event(&mut events).await,
        Some(RealtimeEvent::ClosedAfterHandshake)
    );
    assert_eq!(events.queued_event_count(), 0);
}

#[tokio::test]
async fn one_early_close_is_retried_on_the_next_tick_and_not_reported() {
    let (realtime, listener) = loopback_realtime(Hub::User).await;
    let (_held_tx, held_rx) = oneshot::channel();
    let _requests = serve_hub(
        listener,
        vec![Reply::CloseAfter(CLOSE_RECORD), Reply::HoldUntil(held_rx)],
    );
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("event receiver must be available once"));
    install_token(&realtime, "synthetic-token");
    connect_and_be_closed(&realtime, &mut events).await;

    realtime.inner.watchdog_tick(&mut false).await;

    assert_eq!(
        next_event(&mut events).await,
        Some(RealtimeEvent::Reconnected)
    );
}

#[tokio::test]
async fn a_hub_that_closes_for_a_new_token_as_well_is_reported_again() {
    let (realtime, listener) = loopback_realtime(Hub::User).await;
    let requests = serve_hub(
        listener,
        std::iter::repeat_with(|| Reply::CloseAfter(CLOSE_RECORD))
            .take(5)
            .collect(),
    );
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("event receiver must be available once"));
    install_token(&realtime, "first-token");
    connect_and_be_closed(&realtime, &mut events).await;
    let inner = &realtime.inner;
    let mut awaiting_token = false;
    for token in ["first-token", "second-token"] {
        install_token(&realtime, token);
        for _ in 0..2 {
            inner.watchdog_tick(&mut awaiting_token).await;
        }
    }
    assert_eq!(requests.load(Ordering::Acquire), 5);
    // The new token did not help, so the caller is told that as well.
    for _ in 0..2 {
        assert_eq!(
            next_event(&mut events).await,
            Some(RealtimeEvent::ClosedAfterHandshake)
        );
    }
    assert_eq!(events.queued_event_count(), 0);
}

#[tokio::test]
async fn connect_returns_the_close_of_a_hub_that_just_closed() {
    let (realtime, listener) = loopback_realtime(Hub::User).await;
    let requests = serve_hub(
        listener,
        std::iter::repeat_with(|| Reply::CloseAfter(CLOSE_RECORD))
            .take(6)
            .collect(),
    );
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("event receiver must be available once"));
    install_token(&realtime, "synthetic-token");
    connect_and_be_closed(&realtime, &mut events).await;

    for _ in 0..3 {
        assert!(matches!(
            realtime.connect().await,
            Err(RealtimeError::ClosedAfterHandshake)
        ));
    }
    // The caller knows from `connect`, so recovery does not repeat it.
    for _ in 0..2 {
        realtime.inner.watchdog_tick(&mut false).await;
    }
    assert_eq!(requests.load(Ordering::Acquire), 6);
    assert_eq!(events.queued_event_count(), 0);
}

#[tokio::test]
async fn a_close_record_that_came_with_the_handshake_is_recognized() {
    let (realtime, listener) = loopback_realtime(Hub::User).await;
    let (_held_tx, held_rx) = oneshot::channel();
    let _requests = serve_hub(
        listener,
        vec![
            Reply::CloseAfter(CLOSE_RECORD),
            // Only the record says that this connection is over.
            Reply::CloseInHandshake(held_rx),
        ],
    );
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("event receiver must be available once"));
    install_token(&realtime, "synthetic-token");
    connect_and_be_closed(&realtime, &mut events).await;

    assert!(matches!(
        realtime.connect().await,
        Err(RealtimeError::ClosedAfterHandshake)
    ));
}

#[tokio::test]
async fn a_hub_that_drops_every_connection_without_a_close_is_a_transport_failure() {
    let (realtime, listener) = loopback_realtime(Hub::User).await;
    let requests = serve_hub(
        listener,
        std::iter::repeat_with(|| Reply::DropAfterHandshake)
            .take(5)
            .collect(),
    );
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("event receiver must be available once"));
    install_token(&realtime, "synthetic-token");
    connect_and_be_closed(&realtime, &mut events).await;

    for _ in 0..3 {
        realtime.inner.watchdog_tick(&mut false).await;
    }
    assert!(matches!(
        realtime.connect().await,
        Err(RealtimeError::Transport)
    ));
    // `Disconnected` already said that the hub is down, and no attempt was
    // announced as a connection.
    assert_eq!(requests.load(Ordering::Acquire), 5);
    assert_eq!(events.queued_event_count(), 0);
}

#[tokio::test]
async fn a_logout_sent_before_an_early_close_is_still_delivered() {
    const LOGOUT: &[&str] = &[
        "{\"type\":6}\u{1e}",
        "{\"type\":1,\"target\":\"GatewayLogout\",\"arguments\":[\"Signed out\"]}\u{1e}{\"type\":7}\u{1e}",
    ];
    let (realtime, listener) = loopback_realtime(Hub::User).await;
    let _requests = serve_hub(
        listener,
        vec![Reply::CloseAfter(CLOSE_RECORD), Reply::CloseAfter(LOGOUT)],
    );
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("event receiver must be available once"));
    install_token(&realtime, "synthetic-token");
    connect_and_be_closed(&realtime, &mut events).await;

    realtime.inner.watchdog_tick(&mut false).await;

    for expected in [
        RealtimeEvent::Reconnected,
        RealtimeEvent::SessionRevoked {
            reason: Some("Signed out".to_owned()),
        },
        RealtimeEvent::Disconnected,
    ] {
        assert_eq!(next_event(&mut events).await, Some(expected));
    }
    assert!(matches!(
        realtime.session(),
        Err(RealtimeError::SessionRevoked)
    ));
}

#[tokio::test]
async fn disconnect_does_not_wait_for_a_connection_to_prove_itself() {
    let (realtime, listener) = loopback_realtime(Hub::User).await;
    let (_held_tx, held_rx) = oneshot::channel();
    let requests = serve_hub(
        listener,
        vec![Reply::CloseAfter(CLOSE_RECORD), Reply::HoldUntil(held_rx)],
    );
    let mut events = realtime
        .take_event_receiver()
        .unwrap_or_else(|| panic!("event receiver must be available once"));
    install_token(&realtime, "synthetic-token");
    connect_and_be_closed(&realtime, &mut events).await;

    let (connected, disconnected) = tokio::join!(realtime.connect(), async {
        while requests.load(Ordering::Acquire) < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        // The connection would still need almost two seconds.
        tokio::time::timeout(Duration::from_secs(1), realtime.disconnect()).await
    });

    assert!(matches!(connected, Err(RealtimeError::ConnectionCancelled)));
    assert!(matches!(disconnected, Ok(Ok(()))));
    assert_eq!(events.queued_event_count(), 0);
}

#[tokio::test]
async fn a_disconnect_straight_after_connecting_is_not_held_against_the_hub() {
    let (realtime, listener) = loopback_realtime(Hub::User).await;
    let (end_tx, end_rx) = oneshot::channel::<()>();
    let _requests = serve_hub(listener, vec![Reply::HoldUntil(end_rx)]);
    install_token(&realtime, "synthetic-token");
    realtime
        .connect()
        .await
        .unwrap_or_else(|error| panic!("the hub accepts the connection: {error}"));

    // The hub closes as well, just after the caller asked to disconnect.
    drop(end_tx);
    let _ = realtime.disconnect().await;

    assert!(!realtime.inner.early_close.lock().is_suspected());
}
