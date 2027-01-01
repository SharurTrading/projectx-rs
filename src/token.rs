// SPDX-FileCopyrightText: 2026 Kevin Monaghan
// SPDX-License-Identifier: MIT-0

//! Internal bearer-token storage.

use std::{fmt, sync::Arc};

use parking_lot::Mutex;
use secrecy::{ExposeSecret, SecretString};

/// An owned token plus the revision it was read from.
///
/// Callers may hold this snapshot across network I/O. A rotated token is only
/// committed when the revision still matches, so an older response cannot
/// replace a newer session.
pub(crate) struct TokenSnapshot {
    token: SecretString,
    revision: u128,
    session: u128,
}

/// Opaque identity for one installed bearer-token revision.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct TokenRevision(u128);

/// Identity of one provider session: a full authentication and every
/// validation rotation descended from it. Distinct from
/// [`TokenRevision`], which changes on rotation within the session.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct TokenSession(u128);

impl TokenSession {
    #[cfg(test)]
    pub(crate) const fn new(raw: u128) -> Self {
        Self(raw)
    }
}

impl TokenSnapshot {
    pub(crate) fn expose(&self) -> &str {
        self.token.expose_secret()
    }

    pub(crate) const fn revision(&self) -> TokenRevision {
        TokenRevision(self.revision)
    }

    pub(crate) const fn session(&self) -> TokenSession {
        TokenSession(self.session)
    }
}

impl fmt::Debug for TokenSnapshot {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TokenSnapshot")
            .field("token", &"[REDACTED]")
            .field("revision", &self.revision)
            .field("session", &self.session)
            .finish()
    }
}

#[derive(Debug, Default)]
struct TokenState {
    token: Option<SecretString>,
    revision: u128,
    // Advances only when a full authentication installs a token, so
    // every bearer of one provider session (rotations included) shares
    // the identity while a fresh login never does.
    session: u128,
    authentications_in_flight: u128,
    pending_update: Option<PendingUpdate>,
    // Real-time admission state only: the provider session the venue
    // revoked. It never edits or clears the token; the HTTP session
    // stays the sole token writer.
    realtime_revoked_session: Option<u128>,
}

#[derive(Debug)]
struct PendingRotation {
    basis_revision: u128,
    token: SecretString,
}

#[derive(Debug)]
enum PendingUpdate {
    Invalidate { basis_revision: u128 },
    Rotate(PendingRotation),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum UpdateOutcome {
    Applied,
    Deferred,
    Stale,
}

/// Cancellation-safe ownership of one authentication attempt.
///
/// Full authentication has precedence over token validation. While any
/// attempt is in flight, validation responses cannot rotate the current token.
pub(crate) struct AuthenticationAttempt {
    store: Arc<TokenStore>,
    basis_revision: u128,
    active: bool,
}

impl AuthenticationAttempt {
    /// Commits the token if no other authentication completed first.
    ///
    /// Concurrent successful authentications use first-completion-wins
    /// semantics. Every caller still observes success, but a delayed response
    /// can never replace a token already installed by another attempt.
    pub(crate) fn commit(mut self, token: SecretString) -> bool {
        let mut state = self.store.state.lock();
        let committed = state.revision == self.basis_revision;
        if committed {
            state.token = Some(token);
            state.revision = state.revision.wrapping_add(1);
            state.session = state.session.wrapping_add(1);
            state.pending_update = None;
            // A full authentication starts a new provider session, so a
            // revocation marker for the superseded session no longer
            // fences real-time admission.
            state.realtime_revoked_session = None;
        }
        state.authentications_in_flight = state.authentications_in_flight.saturating_sub(1);
        apply_pending_update(&mut state);
        self.active = false;
        committed
    }
}

impl fmt::Debug for AuthenticationAttempt {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AuthenticationAttempt")
            .field("basis_revision", &self.basis_revision)
            .field("active", &self.active)
            .finish_non_exhaustive()
    }
}

impl Drop for AuthenticationAttempt {
    fn drop(&mut self) {
        if self.active {
            let mut state = self.store.state.lock();
            state.authentications_in_flight = state.authentications_in_flight.saturating_sub(1);
            apply_pending_update(&mut state);
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct TokenStore {
    state: Mutex<TokenState>,
}

impl TokenStore {
    /// Registers a full authentication attempt before its network request.
    pub(crate) fn begin_authentication(self: &Arc<Self>) -> AuthenticationAttempt {
        let basis_revision = {
            let mut state = self.state.lock();
            state.authentications_in_flight = state.authentications_in_flight.saturating_add(1);
            state.revision
        };
        AuthenticationAttempt {
            store: Arc::clone(self),
            basis_revision,
            active: true,
        }
    }

    /// Returns an owned secret snapshot for a network request.
    pub(crate) fn versioned_snapshot(&self) -> Option<TokenSnapshot> {
        let state = self.state.lock();
        if has_pending_update(&state) {
            return None;
        }
        state.token.as_ref().map(|token| TokenSnapshot {
            token: token.clone(),
            revision: state.revision,
            session: state.session,
        })
    }

    /// Applies validation rotation only to the session that was validated.
    pub(crate) fn rotate_if_current(
        &self,
        basis: &TokenSnapshot,
        token: SecretString,
    ) -> UpdateOutcome {
        let mut state = self.state.lock();
        if state.revision != basis.revision {
            return UpdateOutcome::Stale;
        }
        if state.authentications_in_flight != 0 {
            if state.pending_update.is_none() {
                state.pending_update = Some(PendingUpdate::Rotate(PendingRotation {
                    basis_revision: basis.revision,
                    token,
                }));
                return UpdateOutcome::Deferred;
            }
            return UpdateOutcome::Stale;
        }
        state.token = Some(token);
        state.revision = state.revision.wrapping_add(1);
        UpdateOutcome::Applied
    }

    /// Invalidates only the session represented by `basis`.
    ///
    /// A concurrent full authentication takes precedence. If all such attempts
    /// fail or are cancelled, the invalidation is applied when the last attempt
    /// releases its guard.
    pub(crate) fn invalidate_if_current(&self, basis: &TokenSnapshot) -> UpdateOutcome {
        self.invalidate_revision_if_current(basis.revision())
    }

    /// Invalidates only the session identified by an opaque revision.
    pub(crate) fn invalidate_revision_if_current(&self, basis: TokenRevision) -> UpdateOutcome {
        let mut state = self.state.lock();
        if state.revision != basis.0 {
            return UpdateOutcome::Stale;
        }
        if state.authentications_in_flight == 0 {
            state.token = None;
            state.revision = state.revision.wrapping_add(1);
            state.pending_update = None;
            state.realtime_revoked_session = None;
            UpdateOutcome::Applied
        } else if state.pending_update.is_none() {
            state.pending_update = Some(PendingUpdate::Invalidate {
                basis_revision: basis.0,
            });
            UpdateOutcome::Deferred
        } else {
            UpdateOutcome::Stale
        }
    }

    /// Records that the provider revoked `session`.
    ///
    /// This fences real-time connection admission only. The token value
    /// and revision are untouched, so REST handling — including its own
    /// 401 invalidation — is unchanged. A late notice for a superseded
    /// session changes nothing: no hub can connect with its tokens any
    /// more, and it must not displace the current session's own fence.
    pub(crate) fn mark_realtime_session_revoked(&self, session: TokenSession) {
        let mut state = self.state.lock();
        if state.session == session.0 {
            state.realtime_revoked_session = Some(session.0);
        }
    }

    /// Returns whether real-time admission is fenced for `session`.
    pub(crate) fn realtime_session_revoked(&self, session: TokenSession) -> bool {
        self.state.lock().realtime_revoked_session == Some(session.0)
    }

    pub(crate) fn is_authenticated(&self) -> bool {
        self.current_revision().is_some()
    }

    /// Returns the identity of the usable token, if there is one.
    pub(crate) fn current_revision(&self) -> Option<TokenRevision> {
        let state = self.state.lock();
        (state.token.is_some() && !has_pending_update(&state))
            .then_some(TokenRevision(state.revision))
    }

    pub(crate) fn has_viable_session_or_authentication(&self) -> bool {
        let state = self.state.lock();
        state.authentications_in_flight != 0
            || (state.token.is_some() && !has_pending_update(&state))
    }
}

fn has_pending_update(state: &TokenState) -> bool {
    state.pending_update.as_ref().is_some_and(|update| {
        let basis_revision = match update {
            PendingUpdate::Invalidate { basis_revision } => *basis_revision,
            PendingUpdate::Rotate(rotation) => rotation.basis_revision,
        };
        basis_revision == state.revision
    })
}

fn apply_pending_update(state: &mut TokenState) {
    if state.authentications_in_flight != 0 {
        return;
    }
    let Some(update) = state.pending_update.take() else {
        return;
    };
    match update {
        PendingUpdate::Invalidate { basis_revision } if basis_revision == state.revision => {
            state.token = None;
            state.revision = state.revision.wrapping_add(1);
            state.realtime_revoked_session = None;
        }
        PendingUpdate::Rotate(rotation) if rotation.basis_revision == state.revision => {
            state.token = Some(rotation.token);
            state.revision = state.revision.wrapping_add(1);
        }
        PendingUpdate::Invalidate { .. } | PendingUpdate::Rotate(_) => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delayed_authentication_cannot_replace_first_completed_authentication() {
        let store = Arc::new(TokenStore::default());
        let delayed = store.begin_authentication();
        let completed_first = store.begin_authentication();

        assert!(completed_first.commit(SecretString::from("newer-token")));
        assert!(!delayed.commit(SecretString::from("stale-token")));
        assert_eq!(
            store
                .versioned_snapshot()
                .as_ref()
                .map(TokenSnapshot::expose),
            Some("newer-token")
        );
    }

    #[test]
    fn validation_cannot_replace_a_new_authentication() {
        let store = Arc::new(TokenStore::default());
        assert!(
            store
                .begin_authentication()
                .commit(SecretString::from("initial-token"))
        );
        let validation = store
            .versioned_snapshot()
            .unwrap_or_else(|| panic!("fixture token must exist"));
        assert!(
            store
                .begin_authentication()
                .commit(SecretString::from("reauthenticated-token"))
        );

        assert_eq!(
            store.rotate_if_current(&validation, SecretString::from("stale-rotation")),
            UpdateOutcome::Stale
        );
        assert_eq!(
            store
                .versioned_snapshot()
                .as_ref()
                .map(TokenSnapshot::expose),
            Some("reauthenticated-token")
        );
    }

    #[test]
    fn first_validation_completion_wins_for_one_revision() {
        let store = Arc::new(TokenStore::default());
        assert!(
            store
                .begin_authentication()
                .commit(SecretString::from("initial-token"))
        );
        let delayed = store
            .versioned_snapshot()
            .unwrap_or_else(|| panic!("fixture token must exist"));
        let completed_first = store
            .versioned_snapshot()
            .unwrap_or_else(|| panic!("fixture token must exist"));

        assert_eq!(
            store.rotate_if_current(&completed_first, SecretString::from("newer-token")),
            UpdateOutcome::Applied
        );
        assert_eq!(
            store.rotate_if_current(&delayed, SecretString::from("stale-token")),
            UpdateOutcome::Stale
        );
        assert_eq!(
            store
                .versioned_snapshot()
                .as_ref()
                .map(TokenSnapshot::expose),
            Some("newer-token")
        );
    }

    #[test]
    fn cancelled_authentication_releases_validation_fence() {
        let store = Arc::new(TokenStore::default());
        assert!(
            store
                .begin_authentication()
                .commit(SecretString::from("initial-token"))
        );
        let validation = store
            .versioned_snapshot()
            .unwrap_or_else(|| panic!("fixture token must exist"));
        let cancelled = store.begin_authentication();
        drop(cancelled);

        assert_eq!(
            store.rotate_if_current(&validation, SecretString::from("rotated-token")),
            UpdateOutcome::Applied
        );
        assert_eq!(
            store
                .versioned_snapshot()
                .as_ref()
                .map(TokenSnapshot::expose),
            Some("rotated-token")
        );
    }

    #[test]
    fn current_session_is_invalidated_immediately_without_authentication_race() {
        let store = Arc::new(TokenStore::default());
        assert!(
            store
                .begin_authentication()
                .commit(SecretString::from("initial-token"))
        );
        let rejected = store
            .versioned_snapshot()
            .unwrap_or_else(|| panic!("fixture token must exist"));

        assert_eq!(
            store.invalidate_if_current(&rejected),
            UpdateOutcome::Applied
        );
        assert!(store.versioned_snapshot().is_none());
        assert_eq!(store.invalidate_if_current(&rejected), UpdateOutcome::Stale);
    }

    #[test]
    fn stale_invalidation_cannot_clear_a_new_authentication() {
        let store = Arc::new(TokenStore::default());
        assert!(
            store
                .begin_authentication()
                .commit(SecretString::from("initial-token"))
        );
        let rejected = store
            .versioned_snapshot()
            .unwrap_or_else(|| panic!("fixture token must exist"));
        assert!(
            store
                .begin_authentication()
                .commit(SecretString::from("reauthenticated-token"))
        );

        assert_eq!(store.invalidate_if_current(&rejected), UpdateOutcome::Stale);
        assert_eq!(
            store
                .versioned_snapshot()
                .as_ref()
                .map(TokenSnapshot::expose),
            Some("reauthenticated-token")
        );
    }

    #[test]
    fn successful_authentication_supersedes_pending_invalidation() {
        let store = Arc::new(TokenStore::default());
        assert!(
            store
                .begin_authentication()
                .commit(SecretString::from("initial-token"))
        );
        let rejected = store
            .versioned_snapshot()
            .unwrap_or_else(|| panic!("fixture token must exist"));
        let reauthentication = store.begin_authentication();

        assert_eq!(
            store.invalidate_if_current(&rejected),
            UpdateOutcome::Deferred
        );
        assert!(store.versioned_snapshot().is_none());
        assert!(!store.is_authenticated());
        assert!(reauthentication.commit(SecretString::from("reauthenticated-token")));
        assert_eq!(
            store
                .versioned_snapshot()
                .as_ref()
                .map(TokenSnapshot::expose),
            Some("reauthenticated-token")
        );
    }

    #[test]
    fn pending_invalidation_applies_after_cancelled_authentication() {
        let store = Arc::new(TokenStore::default());
        assert!(
            store
                .begin_authentication()
                .commit(SecretString::from("initial-token"))
        );
        let rejected = store
            .versioned_snapshot()
            .unwrap_or_else(|| panic!("fixture token must exist"));
        let cancelled = store.begin_authentication();

        assert_eq!(
            store.invalidate_if_current(&rejected),
            UpdateOutcome::Deferred
        );
        assert!(store.versioned_snapshot().is_none());
        assert!(!store.is_authenticated());
        drop(cancelled);
        assert!(store.versioned_snapshot().is_none());
    }

    #[test]
    fn deferred_rotation_applies_after_cancelled_authentication() {
        let store = Arc::new(TokenStore::default());
        assert!(
            store
                .begin_authentication()
                .commit(SecretString::from("initial-token"))
        );
        let validation = store
            .versioned_snapshot()
            .unwrap_or_else(|| panic!("fixture token must exist"));
        let cancelled = store.begin_authentication();

        assert_eq!(
            store.rotate_if_current(&validation, SecretString::from("rotated-token")),
            UpdateOutcome::Deferred
        );
        assert!(store.versioned_snapshot().is_none());
        assert!(!store.is_authenticated());
        assert!(store.has_viable_session_or_authentication());
        drop(cancelled);

        assert_eq!(
            store
                .versioned_snapshot()
                .as_ref()
                .map(TokenSnapshot::expose),
            Some("rotated-token")
        );
        assert!(store.is_authenticated());
    }

    #[test]
    fn first_deferred_rotation_cannot_be_overwritten_by_a_later_invalidation() {
        let store = Arc::new(TokenStore::default());
        assert!(
            store
                .begin_authentication()
                .commit(SecretString::from("initial-token"))
        );
        let rotation = store
            .versioned_snapshot()
            .unwrap_or_else(|| panic!("fixture token must exist"));
        let rejection = store
            .versioned_snapshot()
            .unwrap_or_else(|| panic!("fixture token must exist"));
        let cancelled = store.begin_authentication();

        assert_eq!(
            store.rotate_if_current(&rotation, SecretString::from("rotated-token")),
            UpdateOutcome::Deferred
        );
        assert_eq!(
            store.invalidate_if_current(&rejection),
            UpdateOutcome::Stale
        );
        drop(cancelled);

        assert_eq!(
            store
                .versioned_snapshot()
                .as_ref()
                .map(TokenSnapshot::expose),
            Some("rotated-token")
        );
    }

    #[test]
    fn first_deferred_invalidation_cannot_be_overwritten_by_a_later_rotation() {
        let store = Arc::new(TokenStore::default());
        assert!(
            store
                .begin_authentication()
                .commit(SecretString::from("initial-token"))
        );
        let rejection = store
            .versioned_snapshot()
            .unwrap_or_else(|| panic!("fixture token must exist"));
        let rotation = store
            .versioned_snapshot()
            .unwrap_or_else(|| panic!("fixture token must exist"));
        let cancelled = store.begin_authentication();

        assert_eq!(
            store.invalidate_if_current(&rejection),
            UpdateOutcome::Deferred
        );
        assert_eq!(
            store.rotate_if_current(&rotation, SecretString::from("rotated-token")),
            UpdateOutcome::Stale
        );
        drop(cancelled);

        assert!(store.versioned_snapshot().is_none());
    }

    #[test]
    fn successful_authentication_supersedes_deferred_rotation() {
        let store = Arc::new(TokenStore::default());
        assert!(
            store
                .begin_authentication()
                .commit(SecretString::from("initial-token"))
        );
        let validation = store
            .versioned_snapshot()
            .unwrap_or_else(|| panic!("fixture token must exist"));
        let reauthentication = store.begin_authentication();

        assert_eq!(
            store.rotate_if_current(&validation, SecretString::from("rotated-token")),
            UpdateOutcome::Deferred
        );
        assert!(reauthentication.commit(SecretString::from("reauthenticated-token")));

        assert_eq!(
            store
                .versioned_snapshot()
                .as_ref()
                .map(TokenSnapshot::expose),
            Some("reauthenticated-token")
        );
    }

    #[test]
    fn realtime_revocation_fences_one_session_without_touching_the_token() {
        let store = Arc::new(TokenStore::default());
        assert!(
            store
                .begin_authentication()
                .commit(SecretString::from("initial-token"))
        );
        let snapshot = store
            .versioned_snapshot()
            .unwrap_or_else(|| panic!("fixture token must exist"));

        store.mark_realtime_session_revoked(snapshot.session());

        assert!(store.realtime_session_revoked(snapshot.session()));
        // The marker is admission state, not a token write: REST readers
        // keep the same session and the same revision.
        assert!(store.is_authenticated());
        assert_eq!(
            store
                .versioned_snapshot()
                .as_ref()
                .map(TokenSnapshot::expose),
            Some("initial-token")
        );
        assert_eq!(
            store.versioned_snapshot().map(|current| current.revision()),
            Some(snapshot.revision())
        );
    }

    #[test]
    fn realtime_revocation_covers_rotation_but_not_reauthentication() {
        let store = Arc::new(TokenStore::default());
        assert!(
            store
                .begin_authentication()
                .commit(SecretString::from("initial-token"))
        );
        let initial = store
            .versioned_snapshot()
            .unwrap_or_else(|| panic!("fixture token must exist"));

        // Rotation happens before the notice is recorded: the rotated
        // bearer belongs to the same revoked session and stays fenced.
        assert_eq!(
            store.rotate_if_current(&initial, SecretString::from("rotated-token")),
            UpdateOutcome::Applied
        );
        let rotated = store
            .versioned_snapshot()
            .unwrap_or_else(|| panic!("rotated token must exist"));
        assert_eq!(rotated.session(), initial.session());
        store.mark_realtime_session_revoked(initial.session());
        assert!(store.realtime_session_revoked(rotated.session()));

        // A full authentication starts a new session and clears the fence.
        assert!(
            store
                .begin_authentication()
                .commit(SecretString::from("reauthenticated-token"))
        );
        let reauthenticated = store
            .versioned_snapshot()
            .unwrap_or_else(|| panic!("reauthenticated token must exist"));
        assert_ne!(reauthenticated.session(), initial.session());
        assert!(!store.realtime_session_revoked(reauthenticated.session()));
    }

    #[test]
    fn a_late_revocation_of_an_older_session_keeps_the_newer_one_fenced() {
        let store = Arc::new(TokenStore::default());
        let mut sessions = Vec::new();
        for token in ["first-token", "second-token"] {
            assert!(
                store
                    .begin_authentication()
                    .commit(SecretString::from(token))
            );
            sessions.push(
                store
                    .versioned_snapshot()
                    .unwrap_or_else(|| panic!("fixture token must exist"))
                    .session(),
            );
        }

        store.mark_realtime_session_revoked(sessions[1]);
        store.mark_realtime_session_revoked(sessions[0]);

        assert!(store.realtime_session_revoked(sessions[1]));
    }

    #[test]
    fn debug_output_redacts_stored_and_snapshotted_tokens() {
        let store = Arc::new(TokenStore::default());
        assert!(
            store
                .begin_authentication()
                .commit(SecretString::from("synthetic-secret-token"))
        );
        let snapshot = store
            .versioned_snapshot()
            .unwrap_or_else(|| panic!("fixture token must exist"));

        assert!(!format!("{store:?}").contains("synthetic-secret-token"));
        assert!(!format!("{snapshot:?}").contains("synthetic-secret-token"));

        let authentication = store.begin_authentication();
        assert_eq!(
            store.rotate_if_current(&snapshot, SecretString::from("synthetic-deferred-secret")),
            UpdateOutcome::Deferred
        );
        assert!(!format!("{store:?}").contains("synthetic-deferred-secret"));
        drop(authentication);
    }
}
