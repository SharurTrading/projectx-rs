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
use tracing::{Event, Level, Metadata, Subscriber, span};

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

#[tokio::test(start_paused = true)]
async fn recovery_without_a_token_is_silent_and_resumes_after_authentication() {
    let warnings = WarningCounter::default();
    let _subscriber = tracing::subscriber::set_default(warnings.clone());
    // Bound but never accepted, so a resumed attempt stays on loopback and
    // ends at its connect deadline.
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
    let inner = &realtime.inner;
    inner.reconnect_enabled.store(true, Ordering::Release);
    inner.start_watchdog();

    // Several five-second watchdog intervals pass with no token.
    tokio::time::sleep(Duration::from_secs(21)).await;
    assert_eq!(inner.generation.load(Ordering::Acquire), 0);
    assert_eq!(warnings.count(), 0);
    assert!(inner.reconnect_enabled.load(Ordering::Acquire));

    assert!(
        inner
            .token
            .begin_authentication()
            .commit(secrecy::SecretString::from("synthetic-token"))
    );
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(inner.generation.load(Ordering::Acquire), 1);
    // A genuine failure is still reported.
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert_eq!(warnings.count(), 1);
}
