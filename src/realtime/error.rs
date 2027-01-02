// SPDX-FileCopyrightText: 2026 Kevin Monaghan
// SPDX-License-Identifier: MIT-0

use thiserror::Error;

use crate::Error as ClientError;

/// Errors returned by the real-time transport.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum RealtimeError {
    /// Authentication has not produced a bearer token.
    #[error("authentication is required before connecting a real-time hub")]
    MissingAuthToken,
    /// Endpoint configuration could not form the hub URL.
    #[error("real-time endpoint configuration is invalid")]
    Endpoint(#[source] ClientError),
    /// The WebSocket transport failed. Details are intentionally omitted
    /// because the connection URL contains a bearer token.
    #[error("WebSocket transport failed")]
    Transport,
    /// The peer did not answer the active WebSocket ping within its deadline.
    #[error("WebSocket ping/pong check timed out")]
    PingTimedOut,
    /// The `SignalR` handshake failed.
    #[error("SignalR handshake failed: {0}")]
    Handshake(&'static str),
    /// A `SignalR` or event payload was malformed.
    #[error("SignalR protocol error: {0}")]
    Protocol(&'static str),
    /// JSON decoding failed.
    #[error("SignalR JSON decoding failed")]
    Decode(#[source] serde_json::Error),
    /// JSON encoding failed before an invocation reached the writer queue.
    #[error("SignalR invocation JSON encoding failed")]
    Encode(#[source] serde_json::Error),
    /// The client is already connected.
    #[error("real-time client is already connected")]
    AlreadyConnected,
    /// Connection setup was cancelled by a concurrent disconnect or shutdown.
    #[error("real-time connection setup was cancelled")]
    ConnectionCancelled,
    /// The WebSocket upgrade did not complete within its bounded deadline.
    #[error("real-time WebSocket upgrade timed out")]
    ConnectionTimedOut,
    /// The provider refused the WebSocket upgrade with HTTP 429, its
    /// documented response when the per-user Market Hub connection limit
    /// is exceeded. Nothing was negotiated. Close connections that are no
    /// longer needed before connecting again. Background recovery of an
    /// established session keeps retrying past it; an explicit `connect`
    /// that returns it is not retried. The provider publishes no `Retry-After`
    /// contract for this response and sent none when it was observed, so none
    /// is carried here.
    #[error("provider refused the real-time WebSocket upgrade with HTTP 429 (connection limit)")]
    ConnectionRateLimited,
    /// The hub refused the bearer token with HTTP 401 at the WebSocket
    /// upgrade. Nothing was negotiated. Authenticate again through the
    /// REST client, then connect. Background recovery of an established
    /// session reports the refusal once as
    /// [`RealtimeEvent::AuthTokenRefused`](crate::RealtimeEvent::AuthTokenRefused)
    /// and keeps trying, less and less often. It does not report a refusal
    /// that `connect` has already returned. An explicit `connect` that
    /// returns this starts no recovery: unless recovery was already running,
    /// call `connect` again after authenticating. A call that needs a socket
    /// returns this while the hub is down and the refused token is still the
    /// current one.
    #[error(
        "the hub refused the bearer token with HTTP 401; authenticate again before reconnecting"
    )]
    AuthTokenRefused,
    /// The hub accepted the connection and the `SignalR` handshake, then closed
    /// straight away. The client does not know why.
    ///
    /// `connect` returns this only when the hub's last connection also ended
    /// within two seconds of being ready without data from the hub. It then
    /// waits up to two seconds for the new connection to last. The first such
    /// close is reported as
    /// [`RealtimeEvent::Connected`](crate::RealtimeEvent::Connected) and
    /// [`RealtimeEvent::Disconnected`](crate::RealtimeEvent::Disconnected).
    /// Background recovery reports the next one as
    /// [`RealtimeEvent::ClosedAfterHandshake`](crate::RealtimeEvent::ClosedAfterHandshake),
    /// which says what to do about it. An explicit `connect` that returns this
    /// starts no recovery: unless recovery was already running, call `connect`
    /// again.
    #[error("the hub closed the real-time connection straight after the handshake")]
    ClosedAfterHandshake,
    /// The provider revoked the session behind the current token
    /// (its `GatewayLogout` notice), so connecting with any token from
    /// that session — validation rotations included — is refused
    /// locally before any network I/O. An invocation the revocation cut
    /// off, or one attempted while the hub is down and the session is
    /// still revoked, returns this too. Authenticate again through the
    /// REST client, then connect.
    #[error("the provider revoked this session; authenticate again before reconnecting")]
    SessionRevoked,
    /// The client is not connected.
    #[error("real-time client is not connected")]
    NotConnected,
    /// The captured socket ended before queue admission; nothing was sent.
    #[error("real-time socket generation is no longer current")]
    StaleGeneration,
    /// The typed subscription does not belong to this client's hub.
    #[error("subscription is not valid for this real-time hub")]
    WrongHub,
    /// The bounded writer queue is full.
    #[error("real-time writer queue is full")]
    SendQueueFull,
    /// The writer task or channel closed.
    #[error("real-time writer is closed")]
    SendClosed,
    /// The single event receiver was dropped.
    #[error("real-time event receiver is closed")]
    EventReceiverClosed,
    /// The pending invocation bound was reached.
    #[error("pending SignalR invocation capacity is exhausted")]
    PendingInvocationCapacity,
    /// A monotonic transport identifier reached its numeric bound.
    #[error("real-time transport identifier capacity is exhausted")]
    IdentifierCapacity,
    /// A `SignalR` invocation was rejected by the provider.
    #[error("SignalR invocation `{target}` was rejected")]
    InvocationRejected {
        /// Provider invocation target.
        target: String,
    },
    /// A Market Hub contract-subscribe invocation returned the provider's
    /// documented `MarketDataSessionReplaced = 4` code: another API-key
    /// session holds the market-data stream and this session was not
    /// subscribed. Nothing about the login, the user hub, or REST is
    /// affected. Expect [`RealtimeEvent::MarketDataReplaced`](
    /// crate::RealtimeEvent::MarketDataReplaced) on the market receiver.
    /// Like every invocation outcome, this result alone never closes the
    /// socket, but it does end the connect request, so recovery cannot take
    /// the stream back if the socket then drops. Disconnect and connect the
    /// market client to take it back deliberately.
    #[error(
        "SignalR invocation `{target}` returned MarketDataSessionReplaced (4); \
         this market-data session was replaced"
    )]
    MarketDataSessionReplaced {
        /// Provider invocation target.
        target: String,
    },
    /// The provider answered a subscribe invocation with a nonzero result
    /// code: nothing was subscribed and no rows will arrive for it. Codes
    /// are the provider's own and unpublished, apart from the one behind
    /// [`Self::MarketDataSessionReplaced`]; `1` has been observed for an
    /// unknown contract or account and `2` for an expired contract.
    #[error("provider refused SignalR subscription `{target}` with code {code}")]
    SubscriptionRefused {
        /// Provider invocation target.
        target: String,
        /// The provider's nonzero result code.
        code: i64,
    },
    /// A `SignalR` invocation timed out.
    #[error("SignalR invocation `{target}` timed out")]
    InvocationTimedOut {
        /// Provider invocation target.
        target: String,
    },
    /// The session ended before an invocation completed.
    #[error("SignalR invocation `{target}` ended with its session")]
    InvocationSessionEnded {
        /// Provider invocation target.
        target: String,
    },
    /// Graceful close did not complete.
    #[error("real-time close handshake did not complete")]
    Close,
}
