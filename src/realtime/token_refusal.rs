// SPDX-FileCopyrightText: 2026 Kevin Monaghan
// SPDX-License-Identifier: MIT-0

//! The bearer token a hub last refused, and when recovery presents it again.

use crate::token::TokenRevision;

/// The longest wait between two attempts, in watchdog ticks: one minute.
const LONGEST_WAIT_TICKS: u32 = 12;

/// What one hub remembers about the token it last refused with HTTP 401.
///
/// A refusal cannot be told apart from a provider fault that answers 401 for a
/// good token, so recovery keeps presenting the token, less and less often:
/// the wait starts at one watchdog tick and doubles to
/// [`LONGEST_WAIT_TICKS`]. Another token is never held back by it, and another
/// kind of failure is retried on the next tick as usual.
///
/// This is admission state only: the HTTP session stays the sole token writer.
#[derive(Debug, Default)]
pub(super) struct TokenRefusal(Option<Refused>);

#[derive(Debug)]
struct Refused {
    revision: TokenRevision,
    wait: u32,
    ticks_to_skip: u32,
}

impl TokenRefusal {
    /// Records a refusal of `revision`; answers whether it is the first since
    /// the hub last accepted a token or refused another one.
    ///
    /// Only a refusal that recovery met lengthens its wait. A caller who asks
    /// again in the meantime must not delay it.
    pub(super) fn record(&mut self, revision: TokenRevision, recovering: bool) -> bool {
        if let Some(refused) = self
            .0
            .as_mut()
            .filter(|refused| refused.revision == revision)
        {
            if recovering {
                refused.wait = refused.wait.saturating_mul(2).min(LONGEST_WAIT_TICKS);
                refused.ticks_to_skip = refused.wait.saturating_sub(1);
            }
            return false;
        }
        self.0 = Some(Refused {
            revision,
            wait: 1,
            ticks_to_skip: 0,
        });
        true
    }

    /// Forgets the refusal, because the hub accepted a token.
    pub(super) fn clear(&mut self) {
        self.0 = None;
    }

    /// Whether `revision` is the refused token.
    pub(super) fn covers(&self, revision: TokenRevision) -> bool {
        self.0
            .as_ref()
            .is_some_and(|refused| refused.revision == revision)
    }

    /// Counts one watchdog tick; answers whether recovery sits it out rather
    /// than present `revision`.
    pub(super) fn skips_tick(&mut self, revision: TokenRevision) -> bool {
        let Some(refused) = self
            .0
            .as_mut()
            .filter(|refused| refused.revision == revision && refused.ticks_to_skip > 0)
        else {
            return false;
        };
        refused.ticks_to_skip -= 1;
        true
    }
}
