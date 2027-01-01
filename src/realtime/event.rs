// SPDX-FileCopyrightText: 2026 Kevin Monaghan
// SPDX-License-Identifier: MIT-0

//! Real-time hub selector and the events a client emits.

use serde_json::Value;

use super::invocation::SignalRInvocation;

/// `ProjectX` real-time hub.
///
/// The hubs are independent: [`crate::Client::realtime`] creates a client
/// for exactly the hub requested, and constructing or connecting one hub
/// never opens the other. An application that does not need live market
/// data can connect only [`Hub::User`]; account monitoring and execution
/// then work without occupying the single API market-data stream.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum Hub {
    /// Market quotes, trades, and depth.
    Market,
    /// Account, order, position, and execution updates.
    User,
}

impl Hub {
    pub(super) const fn path(self) -> &'static str {
        match self {
            Self::Market => "market",
            Self::User => "user",
        }
    }
}

/// Events emitted by a [`crate::RealtimeClient`].
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum RealtimeEvent {
    /// The initial connection completed its `SignalR` handshake.
    Connected,
    /// The transport disconnected.
    Disconnected,
    /// A replacement connection completed its `SignalR` handshake.
    ///
    /// Callers must replay their canonical subscription set after receiving
    /// this event.
    Reconnected,
    /// Transport continuity was lost inside a live socket, or a malformed
    /// record arrived on the user hub, where a silently skipped row could
    /// lose an order, position, or execution update.
    ///
    /// A malformed record on the market hub is skipped and logged instead.
    /// Each observed loss occupies its source-ordered queue position; valid
    /// later records remain available without an acknowledgment. Consumers
    /// choose their own recovery boundary when they receive this notification.
    TransportGap,
    /// Another API-key session for the same user took over the market-data
    /// stream; the provider sent its `GatewayMarketDataReplaced` notice.
    ///
    /// This event is emitted only on [`Hub::Market`] and in source order.
    /// The login itself stays valid: this event is not a revocation, it
    /// fabricates no evidence on the independent [`Hub::User`] client, and
    /// REST calls are unaffected. The displaced generation then ends and
    /// [`Self::Disconnected`] follows, because the provider states that the
    /// replaced connection stops receiving market data.
    ///
    /// Replacement also ends the caller's connect request: background
    /// recovery stays off, because reopening the hub would displace the
    /// other session in turn and two recovering clients would exchange the
    /// stream forever. Call [`connect`](crate::RealtimeClient::connect)
    /// after [`Self::Disconnected`] to take the stream back deliberately.
    ///
    /// The provider does not publish the notice's argument shape, so the
    /// client recognizes the invocation by target alone and retains no
    /// payload for it.
    MarketDataReplaced,
    /// The provider revoked this session; it sent its `GatewayLogout`
    /// notice.
    ///
    /// The provider session that opened this generation is fenced:
    /// neither hub client created from the same [`crate::Client`] (or
    /// clones sharing its session) will reconnect with any token from
    /// that session, validation rotations included, and an explicit
    /// `connect` returns
    /// [`RealtimeError::SessionRevoked`](crate::RealtimeError::SessionRevoked).
    /// Authenticate again through [`crate::Client::authenticate`] — the
    /// HTTP session remains the sole token writer — after which reconnect
    /// with the new session proceeds normally. The fence never edits or
    /// clears the token itself, and REST handling is unchanged.
    ///
    /// The current generation ends after this event and
    /// [`Self::Disconnected`] follows. The provider does not publish the
    /// notice's argument shape, so the client recognizes the invocation
    /// by target alone, whatever its arguments.
    SessionRevoked {
        /// The provider's own words, when the notice's first argument is
        /// text; `None` for a notice with no arguments or another shape.
        reason: Option<String>,
    },
    /// The hub refused the bearer token with HTTP 401 during background
    /// recovery.
    ///
    /// The usual cause is a token that is no longer valid, so log in again
    /// with [`crate::Client::authenticate`]. Recovery presents another token,
    /// from a login or a validation rotation, at its next five-second check.
    /// The client does not log in for you, never edits or clears the token
    /// because of this, and handles REST as before.
    ///
    /// Recovery does not stop. While the hub keeps answering 401 it presents
    /// the same token again after about 5, 10, 20 and 40 seconds, then about
    /// every 60 seconds, so the hub comes back by itself if the refusal was
    /// temporary. [`connect`](crate::RealtimeClient::connect) asks at once.
    ///
    /// The event is not repeated until the hub accepts a token or refuses
    /// another one, so delay a login rather than skip it, and retry one that
    /// fails. Do limit how often you log in: a hub that refuses fresh tokens
    /// as well emits this event for each one. A refusal that `connect` has
    /// already returned is not reported here either, so log in on that error
    /// too.
    ///
    /// The attempt opened no connection. Its generation carries only this
    /// event, and [`Self::Disconnected`] does not follow. An explicit `connect` returns
    /// [`RealtimeError::AuthTokenRefused`](crate::RealtimeError::AuthTokenRefused)
    /// instead of emitting this event.
    AuthTokenRefused,
    /// The hub keeps closing connections straight after the handshake, so it
    /// cannot be used for now.
    ///
    /// It follows a connection that ended within two seconds of being ready
    /// without data from the hub. From then on a connection is announced only
    /// once it has lasted two seconds or carried data, so an unusable hub does
    /// not send [`Self::Reconnected`] and [`Self::Disconnected`] over and over.
    ///
    /// The client does not know why the hub closes, so it does not report this
    /// as a refused login. The user hub has been seen to answer a made-up token
    /// this way, so logging in again with [`crate::Client::authenticate`] may
    /// help, but a fault at the provider looks the same. Limit how often you log
    /// in because of it.
    ///
    /// Recovery keeps trying about every five seconds, with the latest token,
    /// and sends [`Self::Reconnected`] when a connection lasts.
    ///
    /// The event is not repeated until a connection lasts or the hub closes one
    /// opened with another token. A close that `connect` has already returned
    /// is not reported here either. The attempt's generation carries only this
    /// event, and [`Self::Disconnected`] does not follow.
    ClosedAfterHandshake,
    /// A provider type-1 invocation with an exact raw entity retained for typed decoding.
    Invocation(SignalRInvocation),
    /// A decoded `SignalR` JSON message.
    ///
    /// Type-1 invocations are emitted through [`Self::Invocation`]; this
    /// variant carries other application-visible message families.
    Message(Value),
}
