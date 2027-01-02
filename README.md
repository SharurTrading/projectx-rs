<!--
SPDX-FileCopyrightText: 2026 Kevin Monaghan
SPDX-License-Identifier: MIT-0
-->

# projectx-rs

[![CI](https://github.com/SharurTrading/projectx-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/SharurTrading/projectx-rs/actions/workflows/ci.yml)
[![crates.io](https://img.shields.io/crates/v/projectx-client.svg?v=10.0.0)](https://crates.io/crates/projectx-client/10.0.0)
[![docs.rs](https://img.shields.io/docsrs/projectx-client/10.0.0?v=10.0.0)](https://docs.rs/projectx-client/10.0.0/projectx_client/)
[![license: MIT-0](https://img.shields.io/badge/license-MIT--0-blue.svg)](LICENSE)

> [!IMPORTANT]
> Read the [behaviour guide](docs/behaviour-guide.md) before wrapping this client. It records
> how the ProjectX Gateway behaves in practice: row order, timestamp meanings and the gaps a
> wrapper must handle.

An async, provider-native Rust client for the ProjectX Gateway API.

This project is available under the [MIT No Attribution License (MIT-0)](LICENSE). It is an
independent, unofficial client and is not affiliated with, endorsed by, or sponsored by ProjectX
Trading LLC. Users are responsible for complying with the provider's terms and maintaining an active
API subscription where required.

Use the official [ProjectX Gateway API documentation](https://gateway.docs.projectx.com/) as the
reference for provider endpoints, request fields, response payloads, and subscription requirements.
This README documents the additional safety and lifecycle behavior supplied by this client.

The minimum supported Rust version is 1.95.0.

Version 10 follows Semantic Versioning. Public API changes that require downstream source changes
will be released under a new major version; additive APIs and fixes use minor and patch releases.
Provider contract changes can still require callers to update operational behavior, so review the
changelog before upgrading and keep recovery around ambiguous money-moving outcomes.

## Installation

```sh
cargo add projectx-client@10
```

Or add the current major release directly:

```toml
[dependencies]
projectx-client = "10"
```

The complete public API is available on [docs.rs](https://docs.rs/projectx-client).

## Design boundaries

- No trading-platform or application dependencies.
- No environment-file loading or credential persistence.
- Exact `Decimal` values for price, money, and P&L, parsed from the provider's
  JSON digits without an `f64` round-trip.
- Typed provider identifiers rather than interchangeable strings and integers.
- A caller-owned Tokio runtime; the library never creates a hidden runtime.
- Typed errors, redacted credentials, bounded HTTP/WebSocket queues, and no
  automatic retry for money-moving mutations.
- Shared rolling-window REST limits with explicit local and provider-throttle errors.
- SignalR market and user hubs with handshake-gated readiness, invocation
  completions, token-aware reconnects, and explicit transport-gap recovery.
- Deterministic tests use synthetic local fixtures. Live tests are opt-in and read-only.

## Quick start

See the compiled [quick-start example](examples/quick_start.rs) for authentication and active
account discovery.

Applications should source secrets outside this library and must not log credentials or bearer
tokens. See [SECURITY.md](SECURITY.md).

By default a client targets the hosted TopstepX endpoints (`https://api.topstepx.com` with the
`rtc.topstepx.com` hubs). Select the hosted TheFuturesDesk deployment with
`ClientBuilder::endpoints(Endpoints::thefuturesdesk())`, or `Endpoints::custom` for any other
ProjectX Gateway deployment. Both credential types work against either hosted deployment.

### List reads preserve presence

Every successful list read returns `ProviderList`: `Listed` carries an explicit provider array —
including an authoritative empty one that may establish flatness for positions, orders, or
accounts — while `Absent` reports a success envelope that omitted the field or serialized it as
JSON `null`, which is not evidence of an empty set. Only `Listed` rows should flatten a consumer's
view; treat `Absent` as an unproven read. `ProviderList::unwrap_or_empty` recovers the old
flatten-always behavior for callers that do not care about the distinction.

## Feature coverage

The current client surface covers every REST operation in the provider's published Gateway
Swagger document:

- API-key and authorized-application login, logout, status ping, and rotating-token validation
- active-only and general account discovery
- contract availability, text search, and lookup by ID
- historical bars
- historical, open, by-ID, and paginated v2 order search, placement, cancellation, and modification
- open positions, full close, and partial close
- bounded and unbounded execution/trade search

It also implements both documented SignalR hubs, market/user subscription helpers,
bounded event delivery, reconnect notification, and exact provider payload models.

Requests with provider invariants are constructed through validated APIs. In particular,
`HistoryRequest::builder`, `OrderQuery::builder`, `TradeQuery::builder`, `PlaceOrder::builder`,
`ModifyOrder::builder`, `Bracket::new`, and `PartialCloseContract::new` reject invalid ranges,
counts, status codes, or empty mutations before any network request can be admitted.

`OrderType::StopLimit` is retained when decoding provider responses, but the current ProjectX order
placement and bracket references do not document type code `3` as a supported request value.
`PlaceOrder::builder` and `Bracket::new` therefore reject it instead of sending an undocumented
money-moving request.

Money-moving methods never retry automatically. Provider codes documented as pending or unknown,
as well as future codes this crate does not recognize, return `Error::AmbiguousMutation`; reconcile
provider state before retrying. Only endpoint-specific codes documented as definitive rejections
return `Error::Provider`.

The error variants that preserve a provider code also expose the code text the provider publishes
for the responding endpoint, not just a number: `ProviderError::name` carries it, and
`Error::AmbiguousMutation`, `Error::CredentialsRejected`, and `Error::SessionValidationRejected`
carry it alongside their code. The same number means different things to different endpoints, so
`Error::Provider` for code `2` is `OrderRejected` from `Client::place_order` and `OrderNotFound`
from `Client::cancel_order`. Codes the provider does not document stay `None`, and so does any
outcome the client cannot attribute to one provider rejection: session validation returns the unit
`Error::AmbiguousSessionValidation` for every code outside its three definitive rejections, and
that variant carries no code. When no provider rejection was decoded, `Error::AmbiguousMutation`
instead carries an `origin` naming the transport-level evidence through the `AmbiguityOrigin`
enum — transport failure with timeout and connection failures distinguished, an unclassified
HTTP status, a decode failure, a success body missing a required result field, the response-size
limit, inconsistent status fields, or a 429 refusal — so an operator can tell what kind of
ambiguity occurred.

Every `Error::Provider` rejection, from a query or a definitive mutation rejection, also carries
the provider's free-form `errorMessage` through `ProviderError::untrusted_message`, or `None` when
the provider sent `null` or omitted it. The
text is untrusted remote input, passed through unaltered and bounded only by the configured
response-size limit: clean or escape it before displaying or logging it, and decide outcomes from
the code, never from the message. The client never logs it, it never appears in an error's
`Display` output, and `Debug` output shows only `Some("[REDACTED]")` in its place. Ambiguous
outcomes carry no message. A non-text `errorMessage` on a rejection is a decode failure, so on a
mutation it is reported as `Error::AmbiguousMutation`.

### Trailing stops and bracket settings

For `OrderType::TrailingStop`, placement requires `.trail_price(Decimal)` containing an absolute
price level. Modification uses the same input meaning. Search responses expose a distance in price
units in `Order::trail_price`, so copying that field into a modification changes its meaning.
For example, a synthetic sell stop submitted at `104.25` against a last trade of `105.75` and a
`0.25` tick size reads back with a trail distance of `1.50` (six ticks).

The server uses its quote at request arrival to calculate the trail, truncates fractional ticks,
and validates tick alignment and quote availability. Placement rejects distances above 1,000 ticks;
modification has no such limit. See the [placement][order-place] and [modification][order-modify]
references. The builders preserve exact decimal inputs and leave quote-dependent checks to the server.

Bracket tick offsets are signed. The provider applies the sign against the entry side and the
protective leg: a long stop loss needs negative ticks, and the provider rejects the wrong sign with
placement code `2` — for example, "Invalid stop loss ticks (400). Ticks should be less than zero
when longing." `Bracket::new` therefore accepts any nonzero signed `i32` offset and preserves the
exact value through its accessors and serialization, including integer boundaries; only zero and
bracket order types undocumented for requests are rejected locally. The sign is the caller's choice
for the entry side and the protective leg — this crate neither infers nor rewrites it.

Attaching either bracket leg requires Auto OCO Brackets in the account's platform risk settings.
Position Brackets mode produces placement code `2` (`OrderRejected`) and can still return an ID for
the rejected record; the client correctly returns `Error::Provider`, and `ProviderError::order_id`
carries that ID. The record was not accepted, so its ID never implies a working order. A rejected
placement whose `orderId` is not a valid order ID is a decode failure and is reported as
`Error::AmbiguousMutation`. [Cancellation][order-cancel] is
supported only for simulated accounts that are not copy-trading followers; other accounts receive
code `6` (`AccountRejected`).

[order-place]: https://gateway.docs.projectx.com/docs/api-reference/order/order-place/
[order-modify]: https://gateway.docs.projectx.com/docs/api-reference/order/order-modify/
[order-cancel]: https://gateway.docs.projectx.com/docs/api-reference/order/order-cancel/

### Closing positions

`Client::close_contract` closes a whole position and `Client::partial_close_contract` closes an
explicit size, both with a provider market order. Each reports the code text its own endpoint
publishes. For a [partial close][position-partial-close], code `5` is `InvalidCloseSize` (the
provider also returns it when `size` exceeds the open position), code `6` is `OrderRejected`, and
code `9` is `AccountRejected` for live accounts; a [full close][position-close] publishes code `5`
as `OrderRejected` and code `8` as `AccountRejected`.

A partial close that the provider rejects with code `6` covers two causes: a symbol that is not
tradable at the moment, and a contract without a current price. The provider records the closing
order as rejected and returns a null `errorMessage` for both, so the response does not say which
cause applied. The client reports `OrderRejected` and the caller retries once the market is open and
quoting. `OrderPending` and `UnknownError` instead stay `Error::AmbiguousMutation` because the
provider may already have acted; those are codes `7` and `8` for a partial close and `6` and `7`
for a full close.

[position-close]: https://gateway.docs.projectx.com/docs/api-reference/positions/close-positions/
[position-partial-close]: https://gateway.docs.projectx.com/docs/api-reference/positions/close-positions-partial/

### Complete working-order reconciliation

The provider's legacy `search_open_orders` endpoint excludes `Suspended` orders. That omission is
material for bracket orders because inactive stop-loss and take-profit children are suspended until
their parent activates them. Do not use `search_open_orders` alone to construct a complete
working-order mirror.

Use `query_orders` with an `OrderQuery` status filter containing every non-terminal lifecycle state:
`OrderStatus::Open`, `OrderStatus::Pending`, `OrderStatus::PendingCancellation`, and
`OrderStatus::Suspended`. Continue through every requested page before declaring reconciliation
complete; `include_total_count(true)` can request an explicit matching count. Treat the result as a
provider snapshot to translate at the consuming application's boundary.

### Session validation and token rotation

`authenticate()` uses the credential type supplied to the client and stores the bearer token
privately. `Client::builder(Credentials)` selects API-key login. Authorized applications can use
`Client::application_builder(ApplicationCredentials)` to send the provider's five-field
application-login contract. Applications that run for more than a short request cycle can instead
use `authenticate_with_validation(period)`:

See the compiled [session-validation example](examples/session_validation.rs) for periodic
validation and orderly shutdown.

The validator periodically calls the provider's validation endpoint and atomically replaces the
stored token when the provider returns a new one. Token updates are revision-fenced: an older login
or validation request cannot overwrite credentials established by a newer authentication cycle. A
real-time connection snapshots the latest token immediately before every initial connection and
reconnect, so a reconnect does not reuse the token from the original WebSocket session. A token
that receives HTTP 401, a terminal validation code, or an unusable replacement token is immediately
unavailable to new REST and real-time work. If authentication is concurrently replacing that
session, reads fail closed until the race resolves, and the new authentication takes precedence.

The periodic validator stops when the current session is definitively lost and no replacement
authentication is in flight. `SessionValidator::is_finished()` exposes that state; call
`shutdown().await?` to wait for termination and receive the terminal validation error. If shutdown
cancels a request that may already have reached the provider, it returns
`Error::AmbiguousSessionValidation` and invalidates only that request's token revision; authenticate
again before further work. Dropping the guard cancels without waiting. If a validation request is
already admitted, drop synchronously makes that exact token revision unavailable before aborting
the task. Applications that need the terminal result should prefer `shutdown()`.

Direct `validate_session()` calls follow the same rule. Cancellation, a timeout after submission,
an untrustworthy success/error-code pair, an oversized or malformed response, or an unusable rotated
token all fail closed because the provider may already have replaced the old bearer. Definitive
pre-send connection failures and HTTP 429 retain the current revision and remain safely retryable.
`logout()` similarly invalidates only the exact session revision submitted to the provider; an
ambiguous logout cannot erase a newer concurrent authentication, while a definitive pre-send
failure or HTTP 429 retains the existing session.

### Automatic reconnect and subscription replay

A completed SignalR handshake establishes a socket generation. Actual reader/writer failure or
remote closure may reconnect while Connect remains requested; ordinary silence never closes a
healthy socket. Reconnect attempts are serialized and snapshot the current authentication token.
Explicit `disconnect()` disables reconnect, closes and joins socket tasks; cancelling the caller's
close future does not cancel their tracked teardown. Dropping the last `RealtimeClient` owner
cancels its background work.

The client owns no subscription truth. After `RealtimeEvent::Reconnected`, replay the application's
current subscriptions. Use `RealtimeClient::session()` to capture a `RealtimeSession` before spawning
subscription work. Its typed helpers admit only to that exact socket and return `StaleGeneration`
before enqueueing if it has been replaced. A session handle has no disconnect authority and does not
keep the client owner alive. Use `RealtimeEventReceiver::recv_message()` to receive each event with
its `RealtimeGeneration`; `Disconnected` proves both of that generation's socket tasks have stopped.
Late work cannot publish to, settle requests on, or close a replacement generation.

Invocation timeout or cancellation after queue admission remains ambiguous: the provider may have
applied the operation. Only that invocation's pending slot is reclaimed; the socket remains open.
Do not blindly retry an uncertain mutation or infer that an uncertain subscription is absent.

SignalR control traffic remains internal. The client sends a type-6 keepalive after 15 seconds
without an outbound frame and continues processing provider keepalives and invocation completions
across malformed application records. A valid provider close ends the active generation; the
caller’s Connect instruction remains active across remote closure. Only explicit Disconnect,
dropping the owner, or a market stream another session took over cancels recovery. While the session
has no usable token, for example after a REST call returns HTTP 401, recovery logs one warning,
makes no attempt, and resumes after the next `authenticate()`. A token the hub itself refused with
HTTP 401 is different: recovery keeps presenting it, less and less often. WebSocket probes run every
15 seconds; an unanswered probe for 15 seconds ends that failed socket. Ordinary application-data
silence has no deadline.

### Optional market hub

Each `Client::realtime(hub)` call creates an independently owned client for exactly that hub.
Constructing or connecting one hub never opens the other, and no market connection is made
implicitly. An application that does not need live market data can connect only `Hub::User`:
account, order, position, and trade subscriptions, order execution, and REST reconciliation then
work without occupying the single API market-data stream. The compiled
[user-hub-only example](examples/user_hub_only.rs) shows this mode. A deterministic loopback test
proves that an initial user-hub connection and its reconnect perform zero `/hubs/market` upgrades.
Choosing whether to open the market hub is the consumer's profile decision — this crate has no
profile switch of its own.

### Market-stream replacement, session revocation, and the connection limit

The provider's current real-time contract (checked 2026-12-21) distinguishes three situations
that older behaviour conflated. A browser platform session and an API-key market-data stream may
coexist. If a second API-key session for the same user connects to the market hub, the first
stream is replaced: it receives `GatewayMarketDataReplaced`, stops receiving market data, and its
subscribe calls return `MarketDataSessionReplaced = 4`, while the session stays signed in and the
user hub keeps working. Actual session revocation is reported separately as `GatewayLogout`,
after which the provider directs callers to stop reconnecting with that token and authenticate
again. Market hub connections beyond the per-user limit are refused at upgrade with HTTP 429.

This client surfaces each case distinctly:

- `GatewayMarketDataReplaced` on the market hub becomes `RealtimeEvent::MarketDataReplaced`, in
  source order, and ends only that market generation (`Disconnected` follows). It never implies
  revoked authentication, never touches the token, and fabricates no evidence on the independent
  user hub. It also ends that hub's Connect request: background recovery stays off, because
  reopening the hub would displace the other session in turn and two recovering clients would
  exchange the stream forever. Call `connect()` after `Disconnected` to take the stream back
  deliberately. A Market Hub contract-subscribe completion with a numeric result of `4` returns
  `RealtimeError::MarketDataSessionReplaced`; like every invocation outcome, it never closes the
  socket by itself, but it ends the Connect request as the notice does.
- `GatewayLogout` on either hub becomes `RealtimeEvent::SessionRevoked` and ends that generation.
  Its `reason` carries the provider's own words when the notice's first argument is text.
  The provider session that opened the generation is fenced: every hub client sharing it refuses
  to connect or reconnect with any token from that session, validation rotations included
  (`RealtimeError::SessionRevoked` before any network I/O), an invocation the revocation cut off
  returns the same error instead of a generic ended socket, and background recovery stays silent
  instead of retrying with the revoked session's tokens. The fence is admission state only — the
  real-time layer never writes or clears the token, and the HTTP session remains the sole token
  writer. Only a full `authenticate()` installs a new session and clears the fence, after which
  reconnect proceeds normally. REST handling, including its 401 invalidation, is unchanged.
- An HTTP 429 answer to the WebSocket upgrade returns `RealtimeError::ConnectionRateLimited`,
  distinct from a generic transport failure. Close connections that are no longer needed before
  retrying.
- An HTTP 401 answer to the WebSocket upgrade returns `RealtimeError::AuthTokenRefused`. When
  background recovery gets it, that hub emits `RealtimeEvent::AuthTokenRefused` once. Log in again:
  the client does not do it for you, and recovery presents a token from `authenticate()` or a
  validation rotation at its next five-second check. While the hub keeps answering 401, recovery
  presents the refused token again after about 5, 10, 20 and 40 seconds, then about every 60
  seconds, so a temporary refusal clears by itself. An explicit `connect()` asks at once, and a
  refusal it has already returned is not repeated as an event. While the hub is down and the refused
  token is still current, `session()` and subscribe calls return the same error. The token is not
  changed, and the other hub is not affected. The event is not repeated while the hub keeps refusing
  that token, so delay a login rather than skip it, and retry one that fails. Do limit how often you
  log in: a hub that refuses the new token too emits the event again.
- A hub can complete the handshake and then close straight away, as the User Hub did for a made-up
  token. The first time, the caller sees `Connected` or `Reconnected` and then `Disconnected`. After
  that a connection is announced only once it has lasted two seconds or carried data. If the hub
  closes that one as well, recovery emits `RealtimeEvent::ClosedAfterHandshake` once and keeps
  trying about every five seconds. An explicit `connect()` returns
  `RealtimeError::ClosedAfterHandshake` instead, and like any failed `connect()` it starts no
  recovery. The client does not know why the hub closes: logging in again may help, but a provider
  fault looks the same. `session()` and subscribe calls return `RealtimeError::NotConnected`
  meanwhile.

One owner should authenticate again after a revocation: both hubs of the session report it. The same
holds for a refused token, which each hub reports for itself.

Subscribe calls answer with a number. Zero is accepted; every other result on a typed subscribe
target returns `RealtimeError::SubscriptionRefused` with the provider's code, because nothing was
subscribed and no rows will arrive. An unknown contract or account has answered `1` and an expired
contract `2`.

The provider does not publish these wire shapes. They were captured on a practice account on
2026-12-22 and recorded in the [behaviour guide](docs/behaviour-guide.md), beside the documented
contract and the older session observations it supersedes. Notices are still recognized by type-1
invocation target alone, with any or no arguments. The upgrade refusal was observed on 2027-01-01: a
sixth market connection received HTTP 429, and so did an upgrade repeated straight after it, without a
`Retry-After`. The provider does not publish the number, so do not rely on it.

### Ordered transport gaps

Real-time event delivery retains every accepted event without a fixed queue limit. On the market
hub, a malformed SignalR record — invalid JSON, a missing or invalid contract argument, a wrong
argument list, an empty record, or a record missing its terminator — is skipped and logged through
`tracing`. Records before and after it still arrive, and no gap is raised. On the user hub the
same malformed record emits a `TransportGap`, because a silently skipped row there could lose an
order, position, or execution update. A binary frame that is not valid UTF-8 emits a gap on either
hub, since the frame may contain an unknown number of records.

Every observed loss occupies one ordinary FIFO queue position. For input A, malformed record,
B, malformed record, C, the user receiver sees A, `TransportGap`, B, `TransportGap`, C, even when
it was not being polled while the entire batch arrived. Later input on the same socket remains
available. Invocation completions and keepalives continue throughout. A consumer chooses its own
reconciliation or snapshot policy when it reaches a gap before claiming continuity; no
acknowledgment or reconnect is required by the SDK, and a gap does not prove subscriptions ended.

An actual socket failure ends the generation. `Disconnected` follows every accepted event and both
socket-task joins, and a replacement generation's `Reconnected` cannot overtake that terminal.
`RealtimeEventReceiver::queued_event_count()` counts all queued data, gap and lifecycle envelopes;
`oldest_event_age()` measures the oldest of them. Local backlog never creates a gap. The provider's
SignalR messages do not establish a complete source sequence, so consumers still need their own
replay or snapshot policy when continuity cannot be proved.

### Migrating from 7.x

Remove calls to `RealtimeEventReceiver::acknowledge_transport_gap()` and matches on
`RealtimeError::TransportGapPending`. Handle `TransportGap` in source order and apply your own
recovery policy while retaining valid later records. A finite drain uses the captured
`queued_event_count()` directly: gap and lifecycle notifications are included in that count.

### Migrating from 5.x

Version 6 changes every successful list read from `Vec<T>` to `ProviderList<T>`:
`search_active_accounts`, `search_accounts`, `available_contracts`, `search_contracts`,
`retrieve_bars`, `search_orders`, `search_open_orders`, `search_trades`, `query_trades`, and
`search_open_positions` return `ProviderList<T>`, and `OrderPage::orders` is a
`ProviderList<Order>`. Match `ProviderList::Listed` to use the rows and treat
`ProviderList::Absent` — a success envelope that omitted the field or carried JSON `null` — as an
unproven read rather than an empty set; `unwrap_or_empty()` restores the previous flatten-always
behavior. Rejection, status-inconsistency, and malformed-payload handling are unchanged.

`SignalRInvocation::from_value` now borrows the value (`&Value`) instead of consuming it and
returns `Ok(None)` only for a frame whose `type` is another unsigned integer; a missing or
malformed `type` discriminator is a `RealtimeError::Protocol` error, matching the transport
path. `Error::AmbiguousMutation` gains an `origin: Option<AmbiguityOrigin>` field naming the
transport-level evidence whenever no provider rejection was decoded, so constructing the variant
now supplies that field; `AmbiguityOrigin` is exported for matching.

### Migrating from 4.x

Version 5 removes `ClientBuilder::realtime_event_capacity` and
`RealtimeError::EventQueueFull`. Inbound events now remain queued until read or until the receiver
is dropped. Monitor `queued_event_count()` and `oldest_event_age()` for a slow consumer; a late
event is still delivered with its original generation. Keep using `TransportGap` recovery for
malformed records and actual transport loss. Outbound writer and pending-invocation admission remain
bounded and may refuse before a request is sent.

### Migrating from 2.x

Version 3 removes `RealtimeError::OutboundMessageTooLarge` and the corresponding arbitrary
invocation-size ceiling. Configure queue capacities on `ClientBuilder` for your workload.

Version 3 removes the previous implicit disconnect after queue overflow, invocation timeout,
invocation cancellation and inactivity. Consumers must acknowledge nonterminal gaps while their
socket is still connected, retain uncertain subscription outcomes, and distinguish these gaps
from generation-ended evidence. Prefer `recv_message()` and generation-scoped `session()` helpers
when requests overlap reconnect. The provider-native REST and exact-decimal DTO surfaces are
unchanged. No failed invocation is automatically resent.

### Migrating from 3.x

Version 4 adds provider-published error-code fields to three `Error` variants:
`AmbiguousMutation` gains `code` and `name`, while `CredentialsRejected` and
`SessionValidationRejected` gain `name`. Update exhaustive struct patterns and constructors for
those variants; the new fields keep the provider's rejection code available on ambiguous
money-moving outcomes instead of only the operation name. The realtime, REST DTO, and builder
surfaces are unchanged.

## Migrating from 6.x

Version 7 includes the audit fixes in
[#104](https://github.com/SharurTrading/projectx-rs/issues/104), implemented by
[#105](https://github.com/SharurTrading/projectx-rs/pull/105).
`SignalRInvocation::payload()` returns `&serde_json::value::RawValue` and
`entity()` returns `Result<&RawValue, RealtimeError>`. Use `.get()` for exact JSON text;
use `decode` or `decode_batch` to read provider DTOs with exact decimal fields. Handle the
`entity()` error when inspecting a provider data envelope. Converting raw JSON to
`serde_json::Value` opts into that type's numeric precision limits.

Both real-time `invoke` methods borrow an argument slice. Replace owned arguments with
`&arguments`, or use `&[]` / `&[value]`; the caller retains its arguments after a local refusal.
`Error::Configuration` now holds a typed `ConfigurationError`, with `CredentialField` identifying
invalid credential settings without their values. `Error::ValidationAdmission` reports closed or
busy validator admission separately from authentication loss.

## Real-time example

The compiled [real-time example](examples/realtime.rs) demonstrates subscription replay and
transport-gap recovery, and the [user-hub-only example](examples/user_hub_only.rs) demonstrates
running without the optional market hub.

`take_event_receiver()` can be claimed once because events have a single ordered consumer. The
receiver should be drained continuously; do not perform slow reconciliation inline in the receive
loop.

## Real-time capabilities

Typed helpers reject use with the wrong hub before sending anything:

| Hub | Subscription helpers |
| --- | --- |
| `Hub::Market` | contract trades, quotes, and market depth |
| `Hub::User` | accounts plus per-account orders, positions, and trades |

Every helper has a matching unsubscribe operation. `invoke()` remains available for a provider
target that does not yet have a typed helper. Invocations are correlated with SignalR completion
frames and return only after provider acceptance, provider rejection, timeout, or session failure.
Inbound invocation messages expose their target, payload, and entity as raw JSON. Decode an entity
directly from its raw JSON with `serde_json::from_str` to preserve the provider's original numeric
text; routing through `serde_json::Value` can round large integers or decimals before decoding.

## Bounds, retries, and failure behavior

The client makes overload and ambiguous execution visible instead of hiding it:

| Boundary | Behavior |
| --- | --- |
| HTTP response body | Streamed under a configurable byte limit; oversized bodies are rejected. |
| HTTP redirects | Not followed automatically, keeping one admitted attempt equal to one outbound request. |
| Dependency HTTP retries | Disabled; only the client-owned query loop retries, with fresh rate-limit admission per attempt. |
| Safe REST queries | Wait for local rate-limit capacity; transient failures use configurable bounded exponential backoff. The two [exit reads](#optional-exit-reserve) never wait and are sent at most once. |
| Session validation | Revision-fenced and cancellation-safe; ambiguous post-admission outcomes invalidate that exact session and require authentication. |
| Order and position mutations | Never retried automatically because a timeout can have an ambiguous outcome. |
| SignalR outbound queue | Bounded; a full queue returns `SendQueueFull` rather than growing without limit. |
| Pending SignalR invocations | Bounded and completion-correlated; timeout or disconnect fails the caller. |
| SignalR event queue | Unbounded accepted-event retention; depth and oldest-event age expose lag without discarding data. |
| Handshake and shutdown | Readiness requires a valid SignalR handshake; close and completion waits are bounded. |

Cancellation cannot make a submitted mutation safe to repeat. If an application drops a mutation
future after polling has begun, it must treat the outcome as potentially ambiguous and reconcile
provider state before retrying, just as it would after `Error::AmbiguousMutation`.

Outbound real-time control capacities are configurable per hub through `ClientBuilder`:

| Setting | Default | Meaning at saturation |
| --- | --- | --- |
| `realtime_writer_capacity` | 4,096 messages | Refuse the new invocation with `SendQueueFull` before sending it. |
| `realtime_pending_invocation_capacity` | 4,096 invocations | Refuse new admission with `PendingInvocationCapacity` until a pending call settles. |
| `realtime_invocation_timeout` | 15 seconds | End only the caller's wait, retaining an unknown outcome after admission. |

These are bounds on outstanding outbound control work, not limits on active subscriptions.
Completed subscriptions occupy no pending slots. Choose outbound capacities for the provider's
service budget and invocation deadline. ProjectX's published [rate table](https://gateway.docs.projectx.com/docs/getting-started/rate-limits/)
specifies REST endpoints; its [real-time guide](https://gateway.docs.projectx.com/docs/realtime/)
does not give a SignalR invocation rate. The 4,096 defaults are local headroom for the tested
subscription burst, not a claimed provider allowance or a promise that every call completes within
15 seconds. A full control slot refuses before send; a call admitted and then timed out retains an
unknown outcome. The inbound queue has no configured capacity; synthetic
fixtures retain more than 65,536 events while the consumer is paused. Coalesced records yield
during decoding so a running consumer can drain a large batch on a current-thread runtime.

There is no estimated decoded-memory budget and no arbitrary WebSocket frame, message or outbound
invocation byte ceiling. Payloads consume their actual memory; a local event backlog is reported
through receiver lag metrics, never as lost continuity. Read/write buffers use 64 KiB chunks, and the single writer flushes each dequeued
message. Retained gap and lifecycle notifications remain independent of the data queue.

Connection, handshake and close waits are 10, 10 and 5 seconds. Invocation waits include writer-queue
time and can be increased for gateways or batches requiring more than the default 15 seconds.
SignalR keepalives and active WebSocket ping/pong probes continue as described above; ordinary
silence never triggers a disconnect. REST rate budgets remain separately provider-defined.

`ClientBuilder` also supports custom provider endpoints, HTTP timeouts, response-size limits,
explicit proxy configuration, retry counts, and retry delays. The client deliberately ignores
ambient `HTTP_PROXY`, `HTTPS_PROXY`, and `ALL_PROXY` variables; use `ClientBuilder::proxy` when a
proxy is intended. Unknown provider response-enum codes remain
observable through `Unknown(code)` variants rather than being silently discarded. Prices, balances,
fees, and P&L use `rust_decimal::Decimal` throughout provider decoding; provider-native contract
counts and volumes remain integral. Exact REST and SignalR decimal tokens cross a raw JSON-number
boundary without enabling dependency-wide arbitrary-precision Serde behavior; type-1 frames are
emitted as `RealtimeEvent::Invocation` for exact typed decoding. The SignalR codec handles
record-separator framing, messages coalesced with the handshake response, and provider ping/pong
traffic.

Monetary decoding accepts raw JSON numbers and quoted decimal or scientific notation only when
their value is exactly representable by `Decimal` (a 96-bit coefficient and at most 28 decimal
places). Reducible trailing zeros are allowed, including scientific mantissas that require
cancellation before construction. Unsupported precision, overflow and nonzero underflow return a
decode error rather than rounding or becoming zero. Optional monetary fields still accept `null`
and omission. Signed zero retains its sign and a representable supplied scale; an unrepresentable
zero scale is normalized to zero scale. Exponent processing is bounded by input length rather than
exponent magnitude. This corrects the silent rounding reported in
[#52](https://github.com/SharurTrading/projectx-rs/issues/52), without changing prices or balances
to a fixed number of decimal places. `SignalRInvocation::from_value` cannot recover precision
already lost while constructing a `serde_json::Value`; use `from_json` for raw-token typed decoding.

`GatewayQuote` messages are sparse updates rather than guaranteed full snapshots. Accordingly,
`MarketQuote` keeps the symbol and provider `last_updated` timestamp required while representing
prices, change, session statistics, volume, and the separate event timestamp as `Option` values.
Consumers that need a consolidated quote must merge updates by symbol; `None` means unavailable or
not supplied and must not be replaced with a zero price or volume.

Custom remote endpoints must use HTTPS (and therefore WSS for real-time hubs) so API keys and bearer
tokens are never sent in plaintext. Plain HTTP/WS is accepted only for exact loopback hosts used by
local deterministic fixtures, and the builder rejects combining those plaintext fixture endpoints
with an explicit proxy. Ignoring ambient proxy variables also prevents a host environment from
silently redirecting those loopback credentials away from the local machine.

The bearer-bearing WebSocket upgrade runs through a dedicated HTTP/1 client and is fully validated
before the socket enters tungstenite's framing codec. This keeps the token-bearing URI out of
tungstenite's dependency logs; real-time transport errors are intentionally opaque for the same
reason.

## REST rate limits

Local rate limiting is enabled by default and follows the documented
[ProjectX Gateway API](https://gateway.docs.projectx.com/) budgets:

| Endpoint family | Rolling-window budget |
| --- | --- |
| `POST /api/History/retrieveBars` | 50 requests per 30 seconds |
| Every other authenticated REST endpoint | 200 requests per 60 seconds |

The history and general budgets are independent and shared by a `Client` and all of its clones.
Every actual request attempt consumes capacity, including a retry. Login and status ping are not
counted because they are not authenticated requests.

Safe query methods, apart from the two [exit reads](#optional-exit-reserve), wait asynchronously
for capacity without blocking a runtime thread. Rate-limit
waiting happens before the configured HTTP request timeout starts; wrap the complete method future
in `tokio::time::timeout` when an application needs an end-to-end deadline.

Money-moving methods never wait in a local throttle queue. If capacity is unavailable, they return
`Error::LocallyRateLimited`, which guarantees that no request was sent and includes the budget and
minimum retry delay. The same no-request-was-sent guarantee holds for the other pre-send failures
that pass through unmodified — missing authentication, invalid configuration, request-encoding
failure, and endpoint-URL construction. If the provider returns HTTP 429 after a mutation was
sent, the client does not retry and returns `Error::AmbiguousMutation`; reconcile provider state
before deciding what to do.

For query responses, HTTP 429 becomes `Error::ProviderRateLimited`. The client accepts both
delta-seconds and HTTP-date forms of `Retry-After`, applies the longer of that delay and exponential
backoff, and publishes the cooldown to every clone. The two
[exit reads](#optional-exit-reserve) publish the cooldown too but return the 429 at once, without
backoff or retry; they return a transport failure or a server error at once as well. Missing or malformed `Retry-After` falls back to
the configured rolling-window duration; hostile delays are capped at 24 hours.
Applications can supply their UTC clock with `ClientBuilder::wall_clock` for absolute
HTTP dates. After conversion to a delay, the cooldown uses monotonic time.

### Optional exit reserve

The outer wrapper opts in and sizes the reserve for its workload with
`RateLimitConfig::with_exit_reserve(R)` for the initial policy and
`Client::set_exit_reserve(R)` to replace it at runtime. Zero releases the reserve.
The default is zero, and `R` must be smaller than the
general request limit `G`. Reserve units are requests in the general rolling window; the
independent history budget is unchanged.

| Operation | Admission |
| --- | --- |
| `cancel_order`, `close_contract`, `partial_close_contract` | Aggregate count below `G`; can consume reserved capacity |
| `search_open_positions_for_exit`, `query_orders_for_exit` | Aggregate count below `G`; can consume reserved capacity; never wait, never retried, a 429 is `Error::ProviderRateLimited` |
| Other authenticated general requests, including reads, placement, modification, logout and session validation | Aggregate count below `G - R` |
| Both classes | One rolling window and provider cooldown, shared by the client and every clone |

A wrapper can apply its selected reserve when constructing the shared client:

The compiled [exit-reserve example](examples/exit_reserve.rs) demonstrates configuration and
runtime updates.

The configuration and runtime changes are exercised by the credential-free
[configuration example](examples/exit_reserve.rs): `cargo run --example exit_reserve`.
The example's number is illustrative, not a sizing recommendation. Share clones for reads and
exits. One outer coordinator owns this shared policy: serialized updates replace the previous
value, with the last update winning; they are not additive leases or promised permits. Every
admission attempt reads the current policy. A change wakes waiting reads
so they can reconsider capacity immediately. Changes never refund requests, reset timestamps,
clear cooldowns or revoke admitted attempts. Raising the reserve after the aggregate budget is
spent creates no new exit capacity; releasing it restores ordinary access only to unspent capacity. Once exits consume capacity, ordinary reads wait for enough aggregate attempts to expire
to fall below their cap; ordinary mutations refuse immediately when capacity is unavailable.

> [!IMPORTANT]
> This is finite shared capacity, not an exclusive or unlimited Flatten allowance. It does not
> increase the provider limit, bypass cooldown, queue an exit or retry one. The reserve is
> available only to the listed endpoints. Trading state, reserve sizing, account selection and
> recovery belong to the outer wrapper; the SDK does not track positions or infer which order
> requests reduce exposure.

Custom gateways can replace the defaults with `ClientBuilder::rate_limits`. Call
`disable_rate_limits()` only when an external coordinator enforces the limits. Changing a disabled limiter returns `Error::Configuration`, including a zero release.
The built-in state
cannot coordinate independently constructed clients or separate processes using the same
credentials; those deployments still require a shared external limiter.

## Deliberate live validation

Normal tests are credential-free. One ignored live probe compares the checked-in operation manifest
with the provider's public Swagger document. Separate credentialed probes dynamically select the
active MNQ expiry from the available-contract catalog, download recent hourly history, validate the
market SignalR handshake, and require both a decoded MNQ quote and trade/tick event. They never open
the user hub or invoke an order endpoint.

To check only the public REST operation set, run:

```text
cargo test --features live-tests --test gateway_surface -- --ignored
```

The credentialed probes read `PROJECTX_USERNAME` and `PROJECTX_API_KEY` from their process
environment. Inject both values only for the test process through a password manager, CI secret
store, or equivalent ephemeral secret launcher. Do not place them in an `.env` file, shell startup
file, command-line argument, or shell history, and unset any manually exported values immediately
after the probe.

Set `PROJECTX_LIVE_DATA` to exactly `false` for the simulated/evaluation data subscription or `true`
for the live data subscription. The selector is required so the probes cannot silently validate a
different catalog than intended; both values still run against the real ProjectX network. The
probes select the active MNQ contract dynamically so expiry rollover does not stale the test. Run
the streaming probe while MNQ is actively trading: no fresh trade event exists during weekends,
exchange maintenance, holidays, or halts.

When the credentials have been injected deliberately, run:

```text
cargo test --features live-tests --test live_read_only -- --ignored --test-threads=1 --nocapture
```

This deliberately runs three serialized, read-only probes: authentication/contract discovery and
market-hub handshake, recent MNQ history retrieval, and fresh MNQ quote plus trade/tick streaming.
All three must pass for the live validation gate.

A separate probe records how the provider refuses a Market Hub connection past its limit. It logs in
twice, opens market hubs until one is refused, at most 32, prints the status, any `Retry-After` value
and the header names, then closes them all. It needs the same two credentials but no
`PROJECTX_LIVE_DATA` and no active market, and it never subscribes. It is not part of the live
validation gate. It deliberately exceeds a limit the user's other sessions may share, so close them
and run it well away from trading hours. It refuses to start unless
`PROJECTX_EXCEED_CONNECTION_LIMIT` is exactly `true`:

```text
PROJECTX_EXCEED_CONNECTION_LIMIT=true cargo test --features live-tests --test live_connection_limit -- --ignored --nocapture
```

## License

Licensed under the [MIT No Attribution License (MIT-0)](LICENSE).
