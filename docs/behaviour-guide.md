<!--
SPDX-FileCopyrightText: 2026 Kevin Monaghan
SPDX-License-Identifier: MIT-0
-->

# ProjectX behaviour guide

> What the ProjectX Gateway actually does when you use it through this
> client, written down so you do not have to find it out again.

## Who this is for

You are wrapping `projectx-client` inside a trading application: you keep an
account view, place and close orders, and must stay correct when the network
drops. The [README](../README.md) explains what the client guarantees. This
guide explains how the venue behaves around it: in what order rows arrive,
what each timestamp means, and where the gaps are.

Every fact carries one of these labels:

| Label | Meaning |
| --- | --- |
| Documented | Stated in the provider's published API docs or spec |
| Observed | Seen in live use, mostly in recorded practice sessions |
| Client | How this crate behaves, from its source |
| Reported | Told to us by an operator; not captured in a recording |
| Unverified | Plausible, but not proven either way |

The recorded sessions ran on simulated practice accounts in October 2026,
trading one or two micro index futures at a time. An observed fact shows
that something can happen. It does not promise that it always happens.
The dated 2026-10-26 observations below used `projectx-client` 7.0.0;
they extend the earlier recordings rather than proving a complete history.

## Connection

### Login and tokens

- Client: `authenticate()` logs in with a user name and API key.
  Authorized applications use `Client::application_builder`.
- Client: one token is shared by every clone of a `Client` and by the
  hubs it creates. Each hub connect and reconnect takes the latest token.
- Client: use `authenticate_with_validation` for long sessions. It
  renews the token in the background.
- Client: after a REST call returns HTTP 401 the token is unusable. The
  client does not log in again for you. A hub whose socket ends meanwhile
  logs one warning and makes no attempt until you log in again; then it
  reconnects by itself.
- Client: a token a hub refuses with HTTP 401 stays in place for REST. That
  hub sends `RealtimeEvent::AuthTokenRefused` once. Log in again: recovery
  then uses the new token within about five seconds. Until there is one, it
  tries the refused token again after about 5, 10, 20 and 40 seconds, then
  about every 60 seconds, in case the refusal was temporary. `connect()`
  asks at once. If `connect()` returns the refusal first, no event follows
  for it, so log in on that error too.

Client: REST logout and realtime disconnection are separate operations.
Await each owned hub's disconnect outcome and the REST logout outcome before
treating a login as retired. A missing local token or `NotAuthenticated`
alone is not a provider acknowledgement of logout; a refused or unconfirmed
outcome remains unresolved.

### One REST budget for almost everything

Documented, and enforced by the client:

| Requests | Budget |
| --- | --- |
| Bar history | 50 per 30 seconds |
| Every other authenticated call | 200 per 60 seconds |

The second budget is shared by reads, order placement, cancels, closes,
logout and session validation, on every clone of the client. Login and ping
are not counted.

Client: reads wait their turn, except the two exit reads described below.
Money-moving calls never wait. When the window is full, they fail at once
with `Error::LocallyRateLimited`, and nothing was sent.

> [!WARNING]
> A busy read loop can use the whole budget. A close or cancel sent next is
> then refused locally, at exactly the moment you need it. Reads queue;
> exits, the two exit reads included, do not.

### Reserving room for exits

Client: `RateLimitConfig::with_exit_reserve(n)` and
`Client::set_exit_reserve(n)` hold back `n` of the 200 requests. Only
`cancel_order`, `close_contract`, `partial_close_contract` and the two exit
reads, `search_open_positions_for_exit` and `query_orders_for_exit`, may use
them. Everything else stops at `200 - n`.

Client: the exit reads are for an exit that must learn what to close before
it can close it, such as a flatten of an account you have not read yet. They
are admitted like the exit mutations: they never wait, they are sent at most
once, and when the window is full they fail at once with
`Error::LocallyRateLimited`. A 429 on one is a plain
`Error::ProviderRateLimited`, since a read changes nothing at the venue. They
are not retried after a transport failure or a server error either. Size the
reserve for them too: one request for the position search plus one per page of
the order query, for each account an exit must read.

What worked for us:

- Start with the reserve already set, before the first read.
- Size it from what you might have to undo: one request per working order
  to cancel, plus one per account and contract with a position to close,
  plus the exit reads for any account you must read first.
- While anything is unknown (startup, a hub drop, an unanswered order),
  hold the full reserve. We used a cap of 50, which leaves 150 for
  ordinary work.
- Release it only when every account is known to be flat with no orders.

> [!IMPORTANT]
> The reserve shares the one rolling window. Raising it cannot recover
> requests already spent, and it does not bypass a provider 429 cooldown.
> Separate `Client` instances and separate processes do not share a
> budget, even with the same login.

### Two hubs

Documented: there are two SignalR hubs. The market hub carries quotes,
trades and depth. The user hub carries account, order, position and trade
rows for the accounts you subscribe.

- Client: the hubs are independent, and the market hub is optional.
  `Client::realtime(hub)` builds a client for exactly that hub; building
  or connecting one never opens the other. Connect only the user hub and
  accounts, orders, executions and REST all still work, without
  occupying the one API market-data stream — useful when prices come
  from elsewhere or the venue web platform is in use alongside.

- Client: when a socket fails, the client reconnects about every five
  seconds for as long as you have asked it to stay connected. It tries a
  token the hub refused with HTTP 401 less often (see "Login and tokens").
- Client: after a connection that ended within two seconds of being ready
  without data from the hub, the next one is announced only once it has lasted
  two seconds or carried data. If the hub closes that one too, you get
  `RealtimeEvent::ClosedAfterHandshake` once, instead of `Reconnected` and
  `Disconnected` each time. The client keeps trying every five seconds and
  sends `Reconnected` when a connection lasts. `connect()` returns
  `RealtimeError::ClosedAfterHandshake` instead and starts no recovery, so call
  it again unless recovery was already running. A connection that fails without
  a close is retried like any other failure and sends no such event.
- Client: it keeps no subscriptions. After `RealtimeEvent::Reconnected`,
  send every subscription again.
- Observed: rows missed while a hub was down are not replayed. Two
  recorded sessions cut both hubs while a position was closed. In the first,
  the closing trade never arrived on the stream; a later REST trade search
  had it.
- Observed: in the second, a `close_contract` sent during the outage
  answered success over REST. A second `close_contract` on the contract,
  answered 0.5 s after the first with the hubs still down, was refused
  with code 2 (`PositionNotFound`). The first close's order, fill and flat
  position row were never pushed, in the 17 s the capture ran after the
  user hub returned. Nothing on the stream said the position was gone: the
  refusal was the first sign, and a REST position read about 15 s after the
  first close showed it flat. The order and position reads after the
  reconnect all came back empty; no trade read was recorded.
- Observed (practice, 2026-10-27, client 7.0.0): with both hub connections
  cut and held down, `cancel_order` returned successfully for one unfilled
  limit order. Separate open-order and position reads were empty before
  reconnection was released.
- Observed: after a reconnect, the trade that opened a lot can be pushed
  again when the lot closes (see [Fills](#fills-fees-and-pnl)).

Treat `Disconnected` and `TransportGap` as "my view may be stale". Read
orders, positions and trades over REST before you trust the account again.

### When the venue ends your session

Documented (provider real-time contract checked 2026-12-21): three
situations that older records ran together are now stated separately.

- A web-platform session and an API-key market-data stream may run at
  the same time.
- If a second API-key session for the same user connects to the market
  hub, the first market connection receives `GatewayMarketDataReplaced`
  and stops receiving market data, and its subscribe calls return
  `MarketDataSessionReplaced = 4`. The session stays signed in and the
  user hub keeps working. To resume, the venue says to open a new
  market connection, subscribe again, and close the old one.
- Open market connections per user are limited; upgrades beyond the
  limit receive HTTP 429.
- Actual session revocation is separate: the venue sends
  `GatewayLogout` and closes the connection, and directs callers to
  stop reconnecting with that token and authenticate again.

Client: each documented signal reaches you as its own typed outcome,
never as one of the others.

- `GatewayMarketDataReplaced` on the market hub arrives as
  `RealtimeEvent::MarketDataReplaced`, in stream order, and ends only
  that market generation; `Disconnected` follows. Your login, your
  user hub and your REST session are untouched: a replacement is not a
  revocation and raises no user-hub gap. The client does not reconnect
  that hub by itself, because doing so would take the stream back and
  two recovering clients would swap it every few seconds. Call
  `connect` again after `Disconnected` when you want the stream back.
- A market subscribe answered with a numeric completion result of `4`
  fails with `RealtimeError::MarketDataSessionReplaced` and subscribes
  nothing. The socket stays open, because a single invocation outcome
  never ends a generation, but the client will not reconnect the hub by
  itself if that socket later drops.
- A subscribe on either hub answered with any other nonzero result fails
  with `RealtimeError::SubscriptionRefused` and the venue's code. Treat it
  as "nothing will arrive": on the user hub it means missing fills.
- `GatewayLogout` on either hub arrives as
  `RealtimeEvent::SessionRevoked` and ends that generation. Its
  `reason` is the venue's own text when the notice carries any. The client
  then refuses to connect or reconnect any hub with a token from the
  revoked session, validation rotations included
  (`RealtimeError::SessionRevoked`, before any network traffic), and
  background recovery stops retrying with it. Log in again and
  recovery resumes under the new session. The client does not log in
  for you, and the notice never edits the token itself: what the
  venue still serves over REST is the venue's decision (below).
- An HTTP 429 at WebSocket upgrade fails the connect with
  `RealtimeError::ConnectionRateLimited`. Close market connections
  you no longer use and connect again.
- An HTTP 401 at WebSocket upgrade fails the connect with
  `RealtimeError::AuthTokenRefused`. Log in again, then connect. When
  background recovery gets the 401, it arrives as
  `RealtimeEvent::AuthTokenRefused`; log in again and the hub reconnects
  by itself. Recovery keeps trying the refused token too, less and less
  often.
- A hub that accepts connections and closes them straight after the
  handshake arrives as `RealtimeEvent::ClosedAfterHandshake` (see
  [Two hubs](#two-hubs)). The client does not know why, so it does not call
  this a refused login. An invalid token is one known cause, so a login may
  help.

Observed (practice account, 2026-12-22), since the venue publishes none
of these shapes:

- Subscribing takes the stream over, not connecting. A second session's
  open market hub disturbed nothing for five seconds; its first
  subscribe made the first session's hub receive
  `{"type":1,"target":"GatewayMarketDataReplaced","arguments":[]}`.
- The venue leaves the replaced socket open. No market rows follow, and
  a subscribe on it completes with `"result":4`. The user hub and REST
  validation of the replaced session kept working, and the second login
  revoked nothing.
- Subscribing again from the first session took the stream straight back.
- A REST logout pushed `GatewayLogout` with one text argument, "You have
  been signed out.", then a type-7 record and a normal close, to every
  open hub of that login. The logged-out token still opened a user hub
  seconds later, so a refused upgrade does not stand in for the notice.
- A subscribe completes with `"result":0` when accepted, `1` for an
  unknown contract or an account of another login, and `2` for an
  expired contract. An unsubscribe completes with `"result":null`.

Observed (one TopstepX user, 2027-01-01, market closed), for the connection
limit:

- Five market connections opened, and all five were still connected when the
  sixth upgrade was refused with HTTP 429. Two runs gave the same count.
- In the second run, an upgrade straight after that refusal, with a second
  login of the same user, received a 429 as well. Its headers were `date`,
  `content-length`, `connection` and `server`, so there was no `Retry-After`.
- About 90 seconds after the connections were closed, five could be opened
  again.

The venue does not publish the number, so do not build on five. The runs
opened a connection every 250 milliseconds from one address, and sessions of
that user elsewhere were not ruled out. They do not show whether the venue
counts open connections, the rate of new ones, or the address.

Unverified: whether open connections carry on undisturbed after a refusal.

Observed (2027-01-01, market closed), one upgrade to each hub with a made-up
token:

- The Market Hub refused the upgrade with HTTP 401.
- The User Hub accepted the upgrade and the SignalR handshake, then sent a
  type-7 record with no error and a normal close, all within 0.2 seconds.

Unverified: whether a token that was valid and has expired gets the same
answers, and whether the User Hub closes this way for any other reason.

Historical observations (recorded before the documented contract
above; they describe those sessions, not current permission):

- Observed: opening a second full session (REST and hubs) for the same user
  made the venue push `GatewayLogout` to the first session's user hub about
  two seconds later.
  Its message begins "Multiple sessions detected".
- Observed: after that notice, the first session's REST reads still worked,
  its market hub still delivered, and orders were still accepted for at
  least 70 seconds.
- Observed: two REST logins of the same user ran side by side for 90
  seconds without either being logged out.
- Unverified: how long the venue keeps serving after `GatewayLogout`.

Reported (configured practice setup, 2026-10-29): only one active login is
permitted. Frontend and SDK sessions must therefore be sequential. The older
concurrency observations above record what happened in those sessions; they
do not establish permission for this setup or general support for concurrent
applications. The documented contract above now states that a platform
session and an API-key market stream may coexist; whether a given
configured setup permits it remains that setup's rule.

Our advice: on `SessionRevoked`, treat the session as ended. Allow only
cancels and closes, and log in again before reconnecting a hub. Both hubs
report the same revocation, so let one owner do that login. On
`MarketDataReplaced`, decide who owns the market stream: connect the
market client again to take it back, or leave it down — your user
hub and execution are unaffected either way.

### Ambiguous outcomes

Client: a mutation that may have reached the venue, but whose answer is
unclear, returns `Error::AmbiguousMutation`. Timeouts, HTTP 429 after
sending, and "pending" or "unknown" codes all count. The client never
retries it. Read venue state before you decide what to do.

Client: the error's text names the operation and the evidence, for example
`position close outcome is ambiguous (code: 6 OrderPending); reconcile
provider state before retrying`. A request refused before sending reads
`local general rate limit is exhausted; retry after 60s`, with the time left
in the window.

## Data

### Contracts

- Documented: contract ids look like `CON.F.US.MNQ.Z26`: product root, month
  code, two-digit year.
- Observed: some roots differ from the exchange's own. Examples: `EP` is
  `ES`, `ENQ` is `NQ`, `GCE` is `GC`, `EU6` is `6E`. Keep a mapping table.
- Documented: `activeContract` marks the front month on each row. Nothing
  promises exactly one active row per product.
- Documented: contract search returns at most 20 rows.
- Observed: `contract_by_id` also finds months no longer in the available
  list.
- Observed: for pricing, a contract row gives only tick size and tick value.
- Observed: every account row said `simulated: true`, evaluation accounts
  included. You cannot tell practice from evaluation by that flag.
- Observed (2026-10-26): the raw `/api/Account/search` rows carried a
  balance but no currency field. A currency chosen by an integration is not
  a currency stated by that response.

### Bars and history

- Documented: one reply holds at most 20,000 bars. Treat a full reply as
  possibly cut short; we keep each request just under that many intervals.
- Observed: a bar is stamped with the instant its window opens. A
  one-minute bar stamped 22:00:00Z holds 22:00 to 22:01.
- Observed: bars longer than one hour start at the session open, not on
  clock hours. Build those from one-hour bars or smaller.
- Observed: daily, weekly and monthly bars start at a session open, such as
  the Sunday evening open for CME Globex products.
- Client: `include_partial_bar(true)` adds the forming bar.
- Observed: the forming bar's values can include trades after the end you
  asked for.
- Unverified: `BarUnit::Tick`. We used aggregated bars only.

### Trade history

- Client: `search_trades` needs a start time; the end is optional.
  `query_trades` can leave out both, which asks for every trade available.
- Documented: there is no paging, count or cursor. Retention is not stated.
- Observed: in one sample the reply listed the newest trade first. Sort by
  time and id yourself.
- Observed: a trade list read just before a position read missed a trade
  that the position already included. Reading the trades again found it.

### Live market data

- Client: market rows arrive in batches. Read the contract from the frame
  (`invocation.contract_id()`) and decode with `decode_batch`. The rows
  inside name the product symbol, not the month.
- Documented: trade prints carry no trade id, so you cannot de-duplicate
  them by id. The print's type gives the aggressor side.
- Client: quotes are sparse updates. A missing field means "not in this
  update", never zero. Merge them per contract.
- Documented: quotes carry best bid and ask prices but no sizes.
- Documented: a depth row's `volume` is the total volume at its price
  level and `currentVolume` the current volume there. There is no stated
  level count and no documented opening snapshot.
- Observed (2026-11-17, `projectx-client` 8.1.0, one micro index future on
  a practice profile): on a bid, ask or best-price row `volume` is the
  level's resting size after the update, and zero means the level is gone.
  `currentVolume` was zero on every such row, so do not read it as the
  resting size. On a trade row `volume` is the session's traded volume at
  that price and `currentVolume` the size of the print.
- Observed (same session): opening a book sent one reset row, then one
  frame holding the whole book: every resting bid and ask level, the
  session's traded volume by price, and the best bid, best ask, high and
  low. Every row in that frame was stamped `0001-01-01T00:00:00+00:00`.
  Live rows with real timestamps followed. A reset row clears the book;
  after a reconnect, clear your book and rebuild it.
- Observed (same session): live depth rows carried two fields the provider
  does not document, `epoch` and `seq`. `epoch` was always `0`. `seq` rose
  from frame to frame, skipped values and ran out of order inside one
  frame, so it is not a gap check on its own.
- Client: `MarketDepth` carries neither `epoch` nor `seq`.

### Timestamps

No row carries a documented sequence number; the `seq` observed on live
depth rows is described under [Live market data](#live-market-data). Use
ids to match rows, not times.

| Row | Field | What it means |
| --- | --- | --- |
| Trade | `creationTimestamp` | When it executed |
| Order | `creationTimestamp` | When the order was created |
| Order | `updateTimestamp` | The order's latest change |
| Position | `creationTimestamp` | When the position opened |
| Account | none | Balance rows have no time |
| REST reply | none | Order answers have no venue time |

> [!IMPORTANT]
> A position row's `creationTimestamp` is its opening instant. Observed:
> it names the same instant on every later row, including the flat row, to
> the microsecond (see below), and in one reversal it stayed the same while
> the side flipped. It cannot tell you how fresh the row is, or order it
> against trades.

Observed (practice, 2026-10-26, client 7.0.0): two user-hub rows for the
same closing order carried exactly the same native `updateTimestamp`, but
different state:

| Arrival order | `status` | `fillVolume` |
| --- | --- | --- |
| First | 6 (`Pending`) | 0 |
| Second | 2 (`Filled`) | 1 |

Both arrived while one REST order query was in flight. An order's
`updateTimestamp` is therefore not a unique revision or a safe deduplication
key. Preserve arrival order and the full row. This sample does not establish
which hub row a concurrent REST result reflects, or that taking the last
arriving row resolves that ambiguity.

Observed: precision varies by channel and by row.

- Hub rows carry up to seven decimal places (100 ns). Trailing zeros are
  dropped, so a stamp can show fewer: some first pushes have six digits,
  and some later rows five.
- REST trade search cuts times to the microsecond, so a trade's REST time
  can be slightly earlier than its hub time. We saw 400 ns and 900 ns.
- A restated trade (action 1) can carry the coarser time too.
- Other rows restating an earlier instant are cut the same way: a
  position's `creationTimestamp` on every row after its first push, hub and
  REST alike (`05:42:40.5409089` became `05:42:40.540908`), and an order's
  on some later rows (`12:04:55.5494686` became `12:04:55.549468`).
- A cut drops the digits past the sixth, it does not round, so the value
  itself changes, by up to 900 ns.

Compare instants using the precision relation established for their sources.
For the recorded REST/hub truncation, compare the higher-precision instant at
the REST value's precision. Two decodings of the same original payload should
retain the same exact instant; do not truncate every timestamp
indiscriminately. Compare decimal prices by value rather than their trailing
zeros.

Observed (practice, 2026-10-29): a filled order's history rows retained an
`updateTimestamp` earlier than the associated execution's
`creationTimestamp`. Order update time is not an execution watermark. Correlate
by account, order identity, side, size and price; do not require the update
time to be at or after the fill.

## Execution

### Order types

| Code | Type | Notes |
| --- | --- | --- |
| 1 | Limit | Observed |
| 2 | Market | Observed |
| 3 | Stop-limit | Decoded only; see below |
| 4 | Stop (stop-market) | Observed |
| 5 | Trailing stop | Buy and Sell working orders and triggers observed |
| 6 | Join bid | Request observed; returned as Limit, see below |
| 7 | Join ask | Request observed; returned as Limit, see below |

Reported (configured frontend, 2026-10-29): the operator found no trailing-stop
entry, trailing-protection or stop-limit option. This report describes that
frontend setup, not the API's supported request values.

Observed (practice, 2026-10-29, raw REST readback): a frontend JoinBid buy and
a frontend JoinAsk sell each returned an ordinary Limit order (`type: 1`).
Their closing orders were Market (`type: 2`). The frontend labels therefore
supply no observed native type-6 or type-7 order. No offline user-hub capture
was made for these sequential frontend sessions. In those frontend sessions,
types 3, 5, 6 and 7 were unobserved as returned native order types; this does not
establish that the API does not offer those request values.

Observed (practice, 2026-10-29): an SDK-authored Buy trailing stop was seen
working as native type 5, with a positive distance and a changing stop price.
It filled during a restart; the later SDK history read recovered that execution,
and fresh order history retained type 5 with Filled status. No user-hub trade
invocation was retained for that execution. The submitted absolute starting
price, the venue's observed distance and its moving stop remain separate facts;
neither readback term reconstructs the original instruction. The original Buy
capture failed its working-order expectation; a separate exit closed the position.

Observed (practice, 2026-10-29): a Sell trailing order remained working across a
restart with a positive observed distance and a moving stop. It did not trigger
within the original bound; that capture failed and the order was cancelled. A
separate Sell order also showed a positive distance, then filled during cold startup.
A later SDK history read recovered the execution and an explicit close flattened
the position. The retained user-hub trade for the entry was an action-1 restatement
after recovery, not an observed initial trade push. The reads do not recover an
original HTTP body. Both sides have shown positive distances in these samples; they
do not establish a universal distance formula or frontend availability.

- Client: type 3 decodes when the venue reports one. `PlaceOrder::builder`
  and `Bracket::new` refuse it, because the placement docs do not list it
  as a request value.
- Documented: the OpenAPI spec lists type 3. Unverified: whether the venue
  accepts it.
- Client: trailing placement and modification accept an absolute
  `trail_price`; order reads expose a distance there. Request Decimal fields
  serialize as JSON numbers. A quoted decimal in a decoded or re-encoded
  representation does not change that request contract (see the README).
- Observed (practice, 2026-10-29): source-bound SDK Join Bid buy (`type: 6`)
  and Join Ask sell (`type: 7`) requests, each quantity one with no authored
  price, were accepted. Each returned order was an ordinary Limit (`type: 1`)
  and filled with the same native order identity. The retained dispatch and
  client writer establish the request values; the original HTTP request
  bodies were not recorded. These are observations of conversion, not returned
  type-6/type-7 rows or automatic repricing.
- Client: there is no time-in-force field. Every order is good till
  cancelled.
- Documented: modify changes only size and prices. It cannot change type,
  side, contract or duration.

### The order lifecycle on the user hub

Observed:

- User-hub rows come wrapped with an `action` field beside the row data.
- Order rows are always action 1.
- A market order goes `Pending` then `Filled`, with no `Open` row.
- A resting limit or stop shows `Open`.
- A modify is pushed as a new `Open` row with the new size and prices. The
  REST answer carries no terms.
- A cancel is pushed as a `Cancelled` row, usually before the REST answer.
- The placement answer can come before or after the hub rows; usually after.
- A hub `Rejected` row has no message. Only the REST refusal carries the
  venue's words. The REST answer has no venue time, so you cannot order the
  two by time.
- `customTag` must be unique per account. Orders placed elsewhere, and the
  orders behind `close_contract` and `partial_close_contract`, have none.
- Trades carry no tag. Match a trade to its order by `orderId`.

### What arrives first

Observed, on the user hub:

- The order row, trade, position row and balance usually arrive in that
  order, within a few milliseconds.
- In a fast burst, a position row and its trade came before any order row
  naming the order. The placement answer came last.
- A position row can lead its trade, the flat row included: one flat row
  came 0.38 ms before its closing trade. The worst lead we saw was 0.46 ms,
  an entry row.
- Position rows mostly trail their trade, by 0.3 to 11 ms in a burst.
- A balance can be pushed before the trade it includes.
- A balance can repeat an older figure after a newer trade. The right
  figure followed about 1.3 ms later.
- The same balance is often pushed twice.

```mermaid
sequenceDiagram
    participant H as user hub
    participant A as your account view
    H-->>A: position row (long 1)
    H-->>A: trade (orderId names an unknown order)
    H-->>A: balance
    H-->>A: order rows Pending, Filled
    Note over A: REST placement answer arrives last
```

Our advice: hold a fill you cannot match until its order row arrives. Hold
a position row that your fills have not reached yet. Wait a few seconds of
quiet before calling any difference a mismatch; we wait 5 seconds.

### Fills, fees and PnL

Observed:

- A trade with action 0 is a new fill. Action 1 restates an older trade:
  the trade that opened a lot is pushed again when the lot closes, even in
  a session that never saw it. Never book action 1 as a fill.
- Also de-duplicate by trade id, scoped by account.
- `fees` and `commissions` are separate fields. The balance is charged
  both, so add them. One sample, from one practice account: a
  two-contract MNQ fill stated `fees` 0.72 and `commissions` 0.50, 1.22 in
  all. Fee schedules can differ between accounts.
- `profitAndLoss` is set on a trade that closes a position and empty on
  one that opens it.
- One order can fill as several trades at one price: a reversal as a
  closing trade with PnL and an opening trade without; a two-lot exit as one
  trade per lot. They can arrive in any order, within about half a
  millisecond.
- Documented: trades carry a `voided` flag. Observed: no trade was ever
  voided in our sessions.

### Positions

Observed:

- `size` is a quantity, not a signed number. `type` 1 is long and 2 is
  short.
- A held position is action 1. Going flat pushes action 2 with size 0 and
  type 0. That flat row still carries an `averagePrice`; ignore it.
- A reversal (long 1, sell 2) produced one position row, short 1, after
  both trades. The row kept its id and opening time.
- `creationTimestamp` names the same opening instant on every row of the
  position, but its precision varies (see [Timestamps](#timestamps)).
- After a first-in-first-out partial exit, `averagePrice` is the remaining
  lot's own entry price. `partial_close_contract` gave the same figure:
  when it left one of two lots bought together, `averagePrice` stayed at the
  entry price.
- A new position after flat gets a new position id.

### Closing positions

- Client: `close_contract` closes the whole position; `partial_close_contract`
  closes a given size. Both use the exit reserve.
- Observed: each close is carried out as a market order without a tag.
- Observed: `close_contract` leaves working orders working, resting exits
  and bracket legs included (see [Brackets](#brackets)). Cancel them
  yourself.
- Observed: `close_contract` on a flat contract answers code 2
  (`PositionNotFound`) with `errorMessage` null and pushes nothing.
- Observed: code 2 also answers a close whose position an earlier close
  emptied during a hub outage (see [Two hubs](#two-hubs)).
- Observed: a close and a partial close each answer success with no order
  id. Match the close order by account, contract and time.
- Observed: the close's untagged order row, its fill and the flat or reduced
  position can all arrive on the user hub before the REST answer.

Observed (practice, 2026-10-29, client 7.0.0): six one-lot entries across MNQ
and MES were followed by one three-lot close per contract. Trade search
returned twelve distinct trade ids: six entry trades and six closing trades.
Each closing order id was shared by three distinct one-lot trade ids. These
were separate executions, not duplicate rows. The SDK-decoded rows retained
each execution's quantity, fees and optional stated PnL. In this session,
eight order-producing requests yielded twelve trades; request count was not
execution count. This recording does not establish how every multi-lot close
is split.

Observed (practice, 2026-10-29, separate sequential frontend sessions): each
three-lot Limit entry and each three-lot Market close returned one trade row
with size three. Together with the split closes above, this shows that a
three-lot order can be represented by one three-lot execution or by three
one-lot executions in these samples. Neither grouping is a general venue
guarantee.

| Code | `close_contract` | `partial_close_contract` |
| --- | --- | --- |
| 1 `AccountNotFound` | Refused | Refused |
| 2 `PositionNotFound` | Refused | Refused |
| 3 `ContractNotFound` | Refused | Refused |
| 4 `ContractNotActive` | Refused | Refused |
| 5 | `OrderRejected`, refused | `InvalidCloseSize`, refused |
| 6 | `OrderPending`, ambiguous | `OrderRejected`, refused |
| 7 | `UnknownError`, ambiguous | `OrderPending`, ambiguous |
| 8 | `AccountRejected`, refused | `UnknownError`, ambiguous |
| 9 | Undocumented, ambiguous | `AccountRejected`, refused |

Partial-close code 5 also refuses a size above the position.

Client: a refused code is `Error::Provider`; an ambiguous one is
`Error::AmbiguousMutation`.

A flatten that worked for us: cancel every working order, including
suspended bracket children, then close every position. Send each group at
once.

### Refusals we have seen

| Request | Answer |
| --- | --- |
| Modify a filled order | Code 3, "Order not found" |
| Cancel an unknown order id | Code 2, `errorMessage` null |
| Cancel a filled order | Code 5 (ambiguous) |
| Place with a reused `customTag` | Code 2, "custom tag ... unique" |
| Place with size 0 | Code 2, "Invalid order size" |
| Place an off-tick limit | Code 2, but an order is created |
| Long bracket with a positive stop | Code 2, but an order is created |

Observed (practice, 2026-10-27, client 7.0.0): MNQ and MES market orders
returned code 2 `OrderRejected`: "Trading is currently unavailable. The
instrument is not in an active trading status." The hub reported `Pending`
then `Rejected`, with zero fill volume. The preceding contract rows had
`activeContract: true`, and the account row had `canTrade: true`. Those flags
did not establish that the venue would accept orders.

The off-tick refusal also creates an order that the hub reports as
`Rejected`. Its id never means a working order.

Code 5 on a cancel is `UnknownError`. The client reports it as
`AmbiguousMutation`, so read the order before deciding.

### Brackets

- Documented: attaching stop or target legs requires the account's Auto
  OCO Brackets setting. In Position Brackets mode the order is refused with
  code 2, yet a rejected order is created with an id. No endpoint tells you
  the mode; ask the account owner.
- Documented: one stop leg and one target leg at most, each given in ticks.
  Legs have no size field and no price field.
- Observed: ticks are signed against the entry. A long's stop is negative
  and its target positive; a short is the reverse.
- Observed: legs wait as `Suspended` orders, with no prices, until the
  parent fills. Then they are measured from the fill price.
- Documented: `search_open_orders` leaves out suspended orders. Use
  `query_orders` with `Open`, `Pending`, `PendingCancellation` and
  `Suspended`, and read every page.
- Observed: hub rows for legs carry `parentOrderId`, and some carry
  `linkedOrderId`.
- Observed: a one-tick edit to an active stop leg was accepted in both
  directions.
- Observed: cancelling an unfilled parent cancelled its legs. A later cancel
  of a leg answered code 5.
- Observed: with the client disconnected, a target filled and the venue
  cancelled the sibling stop. Brackets run at the venue.
- Observed: an Auto OCO entry that filled kept its target and stop `Open`
  after `close_contract` closed the position. Both legs stayed working on
  every order read for about 11 seconds, until the caller cancelled them.
- Unverified: whether the venue ends a bracket's legs when the position goes
  flat another way (an opposite market order, `partial_close_contract` down
  to zero, a close from another session), and what a leg left working does
  if price reaches it. Only `close_contract` was recorded.
- Unverified: what legs do when the parent fills only in part.

### Copier follower accounts

- Documented: cancellation works only for simulated accounts that are not
  copy-trading followers. Others get code 6 (`AccountRejected`).
- Reported: accounts that follow a venue-hosted copier reject direct
  orders and flatten requests.
- Client: the account row has no field that marks a follower.

Our advice: let the user declare follower accounts. Keep watching them,
send them no orders, and leave them out of your exit reserve. Their reads
still use the shared REST budget.

## Wrapping the SDK

Client: typed REST results retain the fields modelled by the SDK, not unknown
response fields or original JSON formatting. Re-encoding a DTO is not raw
HTTP capture. `ProviderList::Absent` combines omitted and null list fields.
Realtime invocation payload and entity access retain their original JSON;
decoding through `serde_json::Value` can lose numeric-token precision, so use
raw-token typed decoding when that distinction matters.

A short checklist from what we learned:

1. Build one `Client` per login and share its clones. Separate clients do
   not share the rate budget.
2. Set the exit reserve before the first request. Keep it full while
   anything is unknown.
3. Never retry a mutation on your own. On `AmbiguousMutation`, read first.
4. Scope every venue id (order, trade, position) by account.
5. Accept rows in any order: hold unmatched fills and early positions.
6. Ignore trades with action 1, and de-duplicate trades by id.
7. Add `fees` and `commissions` together for the full charge.
8. Use `query_orders` with suspended orders included, never
   `search_open_orders` alone.
9. When a bracketed position goes flat any way but its own legs, read the
   orders and cancel the legs still working. The venue does not end them.
10. After any `Disconnected`, `Reconnected` or `TransportGap`, subscribe
    again and read orders, positions and trades over REST. Missed rows are
    never replayed: a close that REST answered during the gap can leave no
    trace on the stream.
11. Read trades, then positions, then trades again. If the two trade lists
    differ, read again. Separate REST calls are not one snapshot.
12. Treat `ProviderList::Absent` as "unknown", never as "empty".
13. If an order row has terms you cannot use (an unknown type, a leg with no
    price), keep its id so you can still cancel it. Keep the rest of the
    snapshot.
14. Treat `RealtimeEvent::SessionRevoked` (the venue's `GatewayLogout`)
    as the end of the session: log in again before reconnecting, and do
    not expect the client to retry with the revoked token. Log in again on
    `RealtimeEvent::AuthTokenRefused` too, although the client does keep
    trying that token slowly. The event is not repeated while the hub keeps
    refusing it, so delay a login rather than skip it, and retry one that
    fails. Do limit how often you log in: a hub that refuses the new token
    too sends the event again. `RealtimeEvent::ClosedAfterHandshake` means the
    hub cannot be used for now, and the client does not know why. Log in again
    if the login may be stale, with the same limit, and otherwise wait.
15. Treat `RealtimeEvent::MarketDataReplaced` as a market-stream
    ownership decision, not a logout. The market client stays down until
    you connect it again; the user hub and REST keep working regardless.

## Known gaps

These are limits of the venue or of our evidence, not promises.

| Gap | Status |
| --- | --- |
| Sequence number or resume point on hub rows | None documented |
| Atomic snapshot across accounts, orders, positions | Not offered |
| Trade search paging, retention, completeness | Not stated |
| Ids unique across accounts | Not stated |
| Margin on the user hub; a daily PnL figure | Not offered |
| Rate limit for hub invocations | Not published |
| Live samples of types 3, 5, 6 and 7 | Not observed |
| A resting order filled in parts over time | Not seen |
| A voided trade | Not seen |
| Bracket legs on a partly filled parent | Not stated |
| Bracket legs after another way of going flat | Not seen |
| Service after `GatewayLogout` | Revocation documented 2026-12-21; continued service not stated |
| Notice payloads and subscribe result codes | Not published; observed 2026-12-22 (see [When the venue ends your session](#when-the-venue-ends-your-session)) |
| Market connection limit per user | Number not published; a sixth connection was refused 2027-01-01, without a `Retry-After` (see [When the venue ends your session](#when-the-venue-ends-your-session)) |
| Copier follower rejection | Reported, not observed |
| History with `BarUnit::Tick` | Not tested |
