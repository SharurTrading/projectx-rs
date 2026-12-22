<!--
SPDX-FileCopyrightText: 2026 Kevin Monaghan
SPDX-License-Identifier: MIT-0
-->

# ProjectX Rust Client Guide

This guide is the repository contract for writing and reviewing `projectx-client`.

## Mission

Provide a small, provider-native Rust client for the ProjectX Gateway API. The crate must remain
independent of every consuming application. It owns transport, authentication, provider DTOs, and
real-time protocol handling; consumers own routing, portfolios, risk, GUI, storage, and canonical
domain translation.

## Non-negotiables

- **PX-BOUNDARY-01:** No dependency on a consuming trading platform, its crates, types, rules, or
  runtime. Generic Rust ecosystem dependencies are allowed.
- **PX-DECIMAL-01:** Prices, money, balances, fees, and P&L use `rust_decimal::Decimal` in the public
  API. Never expose floating-point values for financial fields.
- **LAW-INVARIANT:** A supposedly impossible branch is not permission to invent
  a business value or silently abandon work. Exhaustive matches, failed
  conversions and missing required state must not fabricate a side, price,
  quantity, identity, account mode or success merely to satisfy the type checker
  or avoid a panic. Prefer a type or function boundary that makes the invalid
  combination unrepresentable; where it remains representable, report a typed
  invariant failure to the owning caller. A bare `return`, `continue`, `None`,
  `Ok(())`, log-only path or `Default` is not a fix when it disguises that
  failure as absence, success or a benign no-op. Legitimate optional values,
  declared defaults and duplicate/stale outcomes remain valid only when they
  express the operation's actual contract. An "unreachable by construction"
  comment or `debug_assert!` alone does not establish a release-build outcome.
  Review verifies the caller handles the failure explicitly, preserves accepted
  evidence and avoids partial business-state mutation. Test a representable
  failure at its owning boundary and assert its observable outcome and state
  preservation, not merely that it does not panic. Existing violations found
  outside the current change receive a tracked issue with the path and required
  outcome.
- **PX-SECRET-01:** Credentials and bearer tokens are never logged, included in errors, persisted,
  or exposed through public token accessors. Debug output is redacted. Remote endpoints require
  authenticated encryption; plain HTTP/WebSocket transport is permitted only for exact loopback
  hosts used by deterministic fixtures. The token-bearing WebSocket HTTP upgrade must not pass
  through a dependency path that logs the request URI or raw headers. Ambient process proxy
  variables are ignored; proxying is an explicit client-builder decision.
- **PX-AUTH-01:** Login sends only `userName` and `apiKey` to `/api/Auth/loginKey`. The HTTP session
  is the sole token writer. Token reads take owned snapshots and never hold a lock across network I/O.
  Token snapshots carry a revision: reauthentication invalidates outstanding validation responses,
  and a rotated token is committed only when the revision it validated is still current. Credential
  replacement is fail-closed: readers cannot use the superseded session while an update is pending,
  successful reauthentication wins the race, and a failed or cancelled authentication restores only
  the first accepted deferred validation result. A validation attempt is guarded from immediately
  before network submission through response decoding: cancellation or any ambiguous post-admission
  outcome invalidates only its exact revision, and only a definitive pre-send failure or HTTP 429 may
  retain that basis. Dropping or shutting down the periodic validator synchronously closes request
  admission and invalidates any already-admitted revision before task cancellation returns control.
- **PX-RESPONSE-01:** Every structured REST response contract requires both `success` and
  `errorCode`, and acceptance requires exactly `success == true` and `errorCode == 0`. Missing or
  contradictory status fields are semantic failures; for mutations and session validation they are
  ambiguous fail-closed outcomes. The sole raw-body exception is the provider-documented,
  unauthenticated `/api/Status/ping`, whose size-bounded body must equal exactly `pong`.
- **PX-ACCOUNT-01:** Active-account discovery sends exactly `onlyActiveAccounts: true` to
  `/api/Account/search`.
- **PX-RUNTIME-01:** The caller owns the async runtime. The library must not create a hidden Tokio
  runtime or block an async executor.
- **PX-TRANSPORT-01:** HTTP responses have a configurable size bound. Outbound real-time control
  admission is caller-configurable with explicit refusal before send, never a quota on active
  subscriptions. Every accepted inbound event is retained in source order without a queue capacity;
  queue depth and oldest-event age expose consumer lag. Do not invent provider payload ceilings or
  estimated-memory charges. Coalesced records yield to a ready consumer rather than monopolizing
  its executor. A websocket is not ready until the SignalR handshake is validated. Real-time
  lifecycle transitions are generation-fenced and single-writer. Invocation cancellation/timeout
  reclaims only its pending slot, never the socket. Malformed market-data records are skipped and
  logged and never gate later records; malformed user-hub records keep the 7.0.0 gap that
  announces itself until the operator rules otherwise (SharurMinus#1193); local backlog never
  produces a gap. Ordinary silence never
  triggers teardown. Actual socket failure and
  remote close permit transport recovery while Connect remains requested. Generation-ended evidence
  follows both socket-task joins. Explicit disconnect and dropping the final client owner cancel
  owned work; operational session handles have no lifecycle authority. The two hubs are
  independently owned: creating or connecting one never opens the other, and the market hub is
  optional. A documented market-stream replacement (`GatewayMarketDataReplaced`, subscribe code
  `MarketDataSessionReplaced = 4`) ends the market hub's Connect request, so recovery never takes
  the stream back from the session that replaced it. The notice also ends the displaced generation;
  the code alone leaves the socket open. Neither implies revoked authentication, writes the token,
  or fabricates evidence on the user hub. A subscribe completion with any other nonzero result is a
  typed refusal, never success. A documented revocation (`GatewayLogout`) fences real-time reconnect for exactly the provider session that
  opened the generation — its validation rotations included, cleared only by full
  reauthentication — without the real-time layer writing the token (PX-AUTH-01). Provider
  notices whose payload shapes are unpublished are classified by invocation target alone, never
  by an invented payload contract, and an HTTP 429 WebSocket upgrade refusal is a typed
  connection-limit error, never a generic transport failure.
- **PX-ORDER-01:** Order placement is not automatically retried because a timeout after submission
  is an ambiguous money-moving outcome. Retry policies must distinguish safe queries from mutations.
  Documented pending/unknown outcomes and unrecognized future mutation codes are ambiguous; only an
  endpoint-specific whitelist of documented definitive rejections may become `ProviderError`.
  Dependency-level HTTP retries stay disabled so the client-owned query loop is the only retry
  authority and every outbound attempt receives rate-limit admission.
- **PX-RATE-01:** Authenticated REST attempts share strict rolling-window budgets across client
  clones: history is 50 requests per 30 seconds and all other endpoints are 200 per 60 seconds.
  Queries may wait asynchronously; mutations fail locally before sending when capacity is exhausted.
  Provider 429 cooldowns are shared and mutations are never retried automatically.
- **PX-VALIDATE-01:** Normal CI is deterministic and credential-free. Live tests are ignored,
  read-only, and deliberately invoked.
- **PX-FOLLOWUP-01 (Follow-ups are issues):** Any follow-up identified in a PR description,
  commit message, review reply, source comment, plan, or documentation must be completed in the
  same change or tracked by a GitHub issue in this repository before merge. Cite the issue number
  or link wherever the work is deferred; reuse an existing issue when it already covers the work.
  This includes gaps discovered outside the current diff and reviewer questions deferred for later.
  Promises such as "later", "out of scope", or "separate PR" do not count as tracking. An untracked
  follow-up is a `[BLOCKER]`. Filing an issue does not waive a blocker or major finding that requires
  changes before merge.
- **PX-ATTRIBUTION-01:** Any GitHub content posted by an AI agent under the account's login must
  disclose AI authorship and state the agent's exact model name. Covered content includes
  pull-request and issue descriptions and comments, reviews and inline review comments,
  discussions, release notes, and any other post or publication. Agents use the account holder's
  login and speak on their behalf, so a generic label such as "an AI assistant" without the exact
  model name is a violation. This binds coding and review agents equally.

## Procedure rules

- **PROC-ATTRIB:** An AI agent posting to GitHub under the operator's login — a PR description, an
  issue, a comment or review reply, an inline comment, a release, any other publication — states the
  EXACT MODEL that authored it in the artifact's own body; a footer line naming the model is the
  usual shape. The post carries the operator's identity while speaking with the agent's judgment,
  and a reader — the operator's future self, a reviewer, an auditor — is owed the distinction
  between the operator's voice and the machine's. The attribution names the model identifier the
  harness reports (e.g. `GLM-5.3`), never a generic "an AI" and never the harness or client
  standing in the model's place, and it lives in the text every reader sees: a machine-readable
  trailer the GitHub UI hides is not disclosure.
- **PROC-ISSUE-TRIAGE:** Every issue is classified when it is created, and a mis-classified one is
  corrected whenever it is touched. Four things, all mandatory: the native issue type (exactly one
  of Bug, Feature, Task), the kind label that spells it (bug / enhancement / task — a fixed 1:1
  mapping onto the type, so a reader filtering by label and a reader filtering by type see the same
  set of work), and the Priority ISSUE FIELD on the issue itself (Urgent / High / Medium / Low),
  defined once at the ORGANIZATION level. It is an issue field — not a project field, and never a
  label: the value travels with the issue instead of living on one board's item, it holds exactly
  one value that is re-set as urgency changes rather than accumulating stale ones, and a label
  would be free to disagree with it. It is read and written through the issue under ordinary repo
  scope — GET/POST on the issue's issue-field-values, with the field id from the organization's
  issue-fields — so a lane that can read the issue can read its priority, and no project scope is
  involved. The priority ladder is: Urgent — the platform is wrong about money, orders, or account
  state right now, or a live session is blocked; other work stops for it. High — it blocks the next
  live session, or the next step of an active plan. Medium — ordinary work, and the DEFAULT: an
  issue nobody has argued is urgent, high, or low is Medium, never unset. Low — polish, nits, and
  anything deferrable without loss. The fourth is the difficulty label — exactly one of
  `difficulty: hard` / `difficulty: medium` / `difficulty: easy` (operator direction 2026-09-18) —
  and it routes the issue to the class of agent that should take it, which is why it is a label
  where priority is a field: it is working state the repository's own issue list filters by, not a
  fact that must travel with the issue. The difficulty ladder is: hard — a frontier agent:
  architecture or identity refactors, money-path and reconciliation semantics, concurrency or
  lifecycle decisions, research-heavy evidence work, wide cross-crate changes. medium — a strong
  coding agent: real engineering on a bounded surface the issue itself already specifies. easy — a
  basic coding agent: mechanical, well-scoped work with a clear acceptance check; operator-only
  trackers (live verification, armed probes, decisions awaiting the operator) are easy because no
  agent performs them at all. Difficulty is judged from the issue's own scope at creation and
  re-set whenever understanding changes. A documentation label sits beside the kind label when
  the work is docs, and any other repository label is welcome; none of those is required.
  An issue missing one of the four is a finding on the next PR that touches it, and in the
  tracker it is a gap the operator is asked to fill rather than a state to leave standing.
- **PROC-PR-TRIAGE:** A PR carries the same classification as the issue it closes, so the tracker
  and the PR list read as one body of work: exactly one kind label (bug / enhancement / task,
  matching what the diff changes), and the same Priority issue field set to its linked issue's
  value — a PR is an issue to the field API, so a reviewer reads the value from the PR itself
  rather than taking it on trust. The label is not redundant with the issue's type — native issue
  types exist on issues only, so on a PR the kind label IS the type, and a PR that omits it is
  unclassified however well its issue is labelled. The priority is INHERITED, never re-argued: a PR
  whose value differs from its issue's is a finding, and a genuine disagreement is settled on the
  issue, where the ladder lives. A PR closing no issue sets its own priority by that same ladder,
  and says in its description why it closes none. The value is never restated as prose in the
  description: one field, one home, and a copy could only be free to disagree with it.
- **PROC-REVIEW:** All work lands via PR into main. The operator manually starts the configured
  review agent for every PR; its findings cite rule IDs from this file. Every review conversation —
  inline, including outdated threads, and recommendations outside the diff in review-summary
  comments — receives an explicit disposition and is resolved before merge, whether relevant or
  adopted or not: relevant adopted findings are fixed, while irrelevant or declined findings are
  resolved with the recorded reason and require no unnecessary code. Human (operator) review is
  required on: anything in `crates/domain/` or `crates/application/`, order/RMS/ledger logic, and
  any new dependency. One FEATURE per PR (operator ruling 2026-09-02): a PR is split only when its
  verification needs separate diffs — a pure-move proof, a red-first pin that must land before the
  change it guards — or when parallel lanes need disjoint files; never by step count or description
  length. A plan's steps are the implementer's checklist, not PR boundaries. A plan whose groups
  only make sense together lands as ONE PR when the operator rules so (2026-09-05: the
  keyed-connection-set and provider-definition plan); the split criteria above govern everything
  else.
- **PROC-DEP-DECIDE:** A dependency finding is an organization decision before it is
  anything external. Whenever work in any SharurTrading repository finds that a
  dependency — crate, library, framework, toolchain, or service — may be defective,
  unsafe, or wrongly chosen, including any dependency behavior that makes a
  repository's own law impossible to follow (hidden retries that defeat mutation
  rules, hidden runtimes that defeat runtime ownership, silent pooling that defeats
  admission control, or any behavior that compromises secret handling,
  cancellation, or ordering guarantees), the discovering agent files an issue in
  the affected repository — or in the platform repository when the finding spans
  repositories — and does nothing else externally. That issue carries the evidence
  (pinned versions, dependency-source citations, affected rule IDs) and the
  operator's requirements; it does not prescribe an upstream fix. Engagement
  outside the SharurTrading organization — opening, commenting on, or reacting to
  issues or pull requests in any third-party repository — is an operator decision
  under PROC-DECIDE, taken only after the internal issue exists and the
  organization has investigated depth and blast radius. An agent may draft the
  upstream report when the operator asks, but never publishes it: no agent opens
  an out-of-organization issue on its own initiative, no matter how obvious the
  upstream responsibility, how small the fix appears, or how certain the defect.
  If the internal investigation concludes the fault is upstream, the outcome is a
  recommendation recorded on the internal issue, and external filing remains the
  operator's act. Canonical text: SharurPlatform PR #1007.
- **PROC_REVIEW_AGENTS** — If you are reviewing an open github PR, leave inline and outside diff comments (and a summary if needed), the type of comment should depend on if it is possible or suitable to do inline. On each comment attribute your model name in line with PROC-ATTRIB.
- **PROC-POST_REVIEW** Assess all inline and outside diff comments + summaries. You have final say on what is valid but all comments must be resolved before we can merge due to rulesets.
- **PROC-ISSUE-CLAIM** — When the operator directs an agent to find and solve an issue itself —
  "take an open issue and implement a full fix, then open a PR and stop until reviewed", possibly
  narrowed by a difficulty label — and not when the operator names a specific issue, the agent
  claims the issue before any work begins. Read every comment on the issue — all of them, not
  just the latest — and confirm it is free: no other agent or session has claimed it, and no open
  PR already addresses it. Another agent's claim is never dismissed or worked around; a claim
  stands until its PR merges or the operator releases it. If the issue is free, immediately
  comment on it that it is taken, naming the exact model identifier per PROC-ATTRIB; then
  implement the complete fix and open a PR referencing the issue, and STOP — the turn ends when
  the PR is open. Wait for operator review: do not poll CI or act on its result — a green run is
  not permission to continue — do not merge, and do not start another issue. If the issue is not
  free, choose a different matching issue; if none is free, say so and stop.

## Rust API standards

- **STYLE-MOD-DECLS** — `mod.rs` contains only the copyright header, module
  documentation and attributes, out-of-line module declarations, and re-exports.
  Type definitions, functions, `impl` blocks, constants, statics, macro definitions
  and test bodies belong in focused sibling files. Enforce this for new modules
  and `mod.rs` files changed by the task; do not launch an unrelated repository-wide
  cleanup. If you touch a mod that has not enforced this yet, it is your duty to
  enforce it at the time of implementation.
- Public APIs are documented and use typed `thiserror` errors.
- Provider IDs are validated newtypes with private fields and conversions.
- Public enums that may grow are `#[non_exhaustive]`.
- Response-only public structs are `#[non_exhaustive]`; configurable request structs use validated
  constructors or builders rather than permitting invalid intermediate states.
- Configuration uses a builder when optional settings exceed two fields.
- Functions borrow inputs unless they must retain or transfer ownership.
- Never use `unwrap`, `expect`, `panic!`, or `unsafe` in production paths.
- Do not hold a synchronization guard across `.await`.
- Every spawned task has explicit cancellation and tracked teardown; dropping a `JoinHandle` is not
  treated as cancellation.
- Organize source by capability; keep `lib.rs` to documentation and selective re-exports.
- Tests in `tests/` exercise the public API. Unit tests cover private parsing and invariants.
- **PX-IDIOMS-01:** New and changed Rust code follows the
  [Rust idioms and patterns review guide](docs/rust-idioms-and-patterns-review.md), and review
  findings cite its check IDs. A reviewer names every pre-existing anti-pattern or non-idiomatic
  idiom the change exposes — inline where it is in the diff, in the review summary where it is
  outside it — so it is fixed or opened as a tracked issue (PX-FOLLOWUP-01). Pre-existing code is
  never grandfathered: an allowance or a tracked issue records the idiomatic outcome, not
  permission to keep or repeat the pattern. Review verifies that new code is idiomatic, not merely
  that it compiles. The guide is a pure Rust guide and must not be edited or used as a place to
  store platform-specific rulings; those belong in this file, and the guide points here.

## Review format

Report correctness and design findings as `[BLOCKER]`, `[MAJOR]`, or `[MINOR]`, cite the rule ID,
file, line, risk, and concrete fix. A blocker or major finding requires changes before merge.

## Release gate

Every crates.io or GitHub release must originate from a reviewed pull request and the exact merged
commit on `main`. Direct pushes to protected branches, force-pushes, publishing from a dirty or
unmerged worktree, and moving or replacing a published version tag are prohibited.

Follow the step-by-step procedure in [RELEASING.md](RELEASING.md) for choosing a version, preparing
the release pull request, and publishing after merge. This section is the normative gate; if the
guide and this section ever disagree, this section wins.

Before merging a release pull request:

1. Complete a secret and proprietary-content scan, including Git history.
2. Confirm all fixtures are synthetic and all documentation is public-safe.
3. Review the public API against the compatibility policy and classify the Semantic Versioning
   impact.
4. Update the crate version, lockfile, changelog, and release-facing documentation in the same PR.
5. Run formatting, strict Clippy, tests, rustdoc, package verification, dependency, license, and
   secret checks; require the release PR and post-merge `main` CI runs to pass.

After the release PR merges and `main` CI passes, publish that exact commit to crates.io, create an
annotated `v<version>` tag pointing to it, push the tag without force, and create the matching GitHub
release. Verify the crate can be resolved and compiled from crates.io before considering the release
complete.
