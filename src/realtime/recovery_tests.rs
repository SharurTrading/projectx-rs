// SPDX-FileCopyrightText: 2026 Kevin Monaghan
// SPDX-License-Identifier: MIT-0

//! Unit tests for background recovery while no bearer token is available.

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use tokio::net::TcpListener;
use tracing::{Dispatch, Event, Level, Metadata, Subscriber, span, subscriber::DefaultGuard};

use super::RealtimeClient;
use super::event::Hub;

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

/// Builds a hub whose endpoints accept a connection and never answer it, so a
/// recovery attempt stays on loopback and ends at its connect deadline.
async fn unanswered_realtime() -> (RealtimeClient, TcpListener) {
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
    let realtime = crate::Client::builder(credentials)
        .endpoints(endpoints)
        .build()
        .unwrap_or_else(|error| panic!("fixture client must build: {error}"))
        .realtime(Hub::User);
    (realtime, listener)
}

#[tokio::test(start_paused = true)]
async fn recovery_without_a_token_warns_once_and_resumes_after_authentication() {
    let (warnings, _guards) = count_warnings();
    let (realtime, _listener) = unanswered_realtime().await;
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
    let (realtime, _listener) = unanswered_realtime().await;
    let inner = &realtime.inner;
    inner.reconnect_enabled.store(true, Ordering::Release);
    inner.start_watchdog();

    drop(realtime.take_event_receiver());
    tokio::time::sleep(Duration::from_secs(6)).await;

    assert!(!inner.reconnect_enabled.load(Ordering::Acquire));
    assert!(inner.watchdog_task.lock().is_none());
    assert_eq!(inner.generation.load(Ordering::Acquire), 0);
}
