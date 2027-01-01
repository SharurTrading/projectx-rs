// SPDX-FileCopyrightText: 2026 Kevin Monaghan
// SPDX-License-Identifier: MIT-0

//! A hub that accepts a connection and closes it straight after the handshake.

use std::time::Duration;

use futures_util::StreamExt as _;
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::{Error as TungsteniteError, Message};

use crate::token::TokenRevision;

use super::error::RealtimeError;
use super::invocation::{SIGNALR_TERMINATOR, SignalRFrame};

/// A connection that ends sooner than this ended straight after its handshake.
/// The User Hub closed within 0.2 seconds when it was observed.
pub(super) const SETTLING_TIME: Duration = Duration::from_secs(2);

/// Whether one hub's connections last.
///
/// The cause of an early close is not known, so it never holds recovery back:
/// the hub is tried on every watchdog tick, as after any other failure.
#[derive(Debug, Default)]
pub(super) struct EarlyClose {
    // When the current connection was ready, until it ends or the hub sends
    // data of its own on it.
    ready: Option<(u64, Instant)>,
    // The last ready connection ended early, so the next one is announced only
    // after it has settled.
    suspected: bool,
    // The token of the last connection that did not settle.
    unsettled: Option<TokenRevision>,
}

impl EarlyClose {
    pub(super) fn connection_ready(&mut self, generation: u64) {
        self.ready = Some((generation, Instant::now()));
    }

    /// Notes what the hub sent. Data of its own shows that it serves this
    /// connection, so whatever ends it later is not an early close.
    pub(super) fn frame_received(&mut self, generation: u64, text: &str) {
        if self.ready.is_some_and(|(ready, _)| ready == generation) && heard(text) == Heard::Data {
            self.ready = None;
        }
    }

    /// Notes the end of a ready connection that the caller did not ask for.
    pub(super) fn connection_ended(&mut self, generation: u64) {
        if let Some((_, since)) = self.ready.take_if(|(ready, _)| *ready == generation)
            && since.elapsed() < SETTLING_TIME
        {
            self.suspected = true;
        }
    }

    pub(super) fn is_suspected(&self) -> bool {
        self.suspected
    }

    /// Forgets earlier closes, because a connection settled.
    pub(super) fn connection_settled(&mut self) {
        self.suspected = false;
        self.unsettled = None;
    }

    /// Notes that a connection opened with `revision` did not settle; answers
    /// whether that is news since one last settled.
    pub(super) fn connection_unsettled(&mut self, revision: TokenRevision) -> bool {
        self.unsettled.replace(revision) != Some(revision)
    }
}

/// What one text frame says about whether the hub serves a new connection.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Heard {
    /// Keepalives and answers to the client's own calls.
    Nothing,
    Close,
    /// Anything else. The ordinary reader decides what it means.
    Data,
}

fn heard(text: &str) -> Heard {
    for record in text.split_terminator(SIGNALR_TERMINATOR) {
        match serde_json::from_str::<SignalRFrame<'_>>(record).map(|frame| frame.message_type()) {
            Ok(Ok(3 | 6)) => {}
            Ok(Ok(7)) => return Heard::Close,
            _ => return Heard::Data,
        }
    }
    Heard::Nothing
}

/// Waits until a connection has lasted [`SETTLING_TIME`] after its handshake,
/// or the hub has sent data of its own.
///
/// Returns the message that ended the wait, if one did, for the ordinary
/// reader. `handshake_tail` came with the handshake and stays with the caller.
/// Earlier messages mean nothing to the reader, because no call is waiting for
/// an answer yet, and are dropped.
///
/// # Errors
///
/// Returns [`RealtimeError::ClosedAfterHandshake`] when the hub closes first,
/// and [`RealtimeError::Transport`] when the socket fails without a close.
pub(super) async fn settle<S>(
    stream: &mut S,
    handshake_tail: Option<&str>,
) -> Result<Option<Message>, RealtimeError>
where
    S: futures_util::Stream<Item = Result<Message, TungsteniteError>> + Unpin,
{
    match heard(handshake_tail.unwrap_or_default()) {
        Heard::Nothing => {}
        Heard::Close => return Err(RealtimeError::ClosedAfterHandshake),
        Heard::Data => return Ok(None),
    }
    let first_message = async {
        loop {
            let message = match stream.next().await {
                Some(Ok(Message::Close(_))) | None => {
                    return Err(RealtimeError::ClosedAfterHandshake);
                }
                Some(Err(_)) => return Err(RealtimeError::Transport),
                Some(Ok(message)) => message,
            };
            let heard = match &message {
                Message::Text(text) => heard(text.as_ref()),
                Message::Binary(bytes) => std::str::from_utf8(bytes).map_or(Heard::Data, heard),
                _ => Heard::Nothing,
            };
            match heard {
                Heard::Nothing => {}
                Heard::Close => return Err(RealtimeError::ClosedAfterHandshake),
                Heard::Data => return Ok(Some(message)),
            }
        }
    };
    // `timeout` polls the socket first, so a close that is already waiting
    // wins over a deadline that passed while the executor was busy.
    tokio::time::timeout(SETTLING_TIME, first_message)
        .await
        .unwrap_or(Ok(None))
}
