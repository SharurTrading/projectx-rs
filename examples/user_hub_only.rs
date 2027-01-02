// SPDX-FileCopyrightText: 2026 Kevin Monaghan
// SPDX-License-Identifier: MIT-0

//! Connects only the user hub, leaving the API market-data stream free.
//!
//! The market hub is optional: account monitoring and execution work
//! over the user hub and REST while no market connection is ever
//! opened, so the single API market-data stream stays available to
//! another tool and this session can coexist with the web platform.

use projectx_client::{Client, Credentials, Hub, ProviderList, RealtimeEvent};

#[derive(Debug, thiserror::Error)]
#[error("the real-time event receiver was already claimed")]
struct ReceiverAlreadyClaimed;

#[derive(Debug, thiserror::Error)]
#[error("the provider omitted the active account list")]
struct AccountListAbsent;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::builder(Credentials::new("user", "api-key")?).build()?;
    client.authenticate().await?;

    let ProviderList::Listed(accounts) = client.search_active_accounts().await? else {
        return Err(AccountListAbsent.into());
    };
    let Some(account) = accounts.first().map(|account| account.id) else {
        return Ok(());
    };

    // Only Hub::User is created and connected; /hubs/market is never
    // negotiated by this process.
    let realtime = client.realtime(Hub::User);
    let mut events = realtime
        .take_event_receiver()
        .ok_or(ReceiverAlreadyClaimed)?;
    realtime.connect().await?;
    realtime.subscribe_accounts().await?;
    realtime.subscribe_orders(account).await?;
    realtime.subscribe_positions(account).await?;
    realtime.subscribe_trades(account).await?;

    while let Some(event) = events.recv().await {
        match event {
            RealtimeEvent::Reconnected => {
                // Replay the application's canonical subscription set.
                realtime.subscribe_accounts().await?;
                realtime.subscribe_orders(account).await?;
                realtime.subscribe_positions(account).await?;
                realtime.subscribe_trades(account).await?;
            }
            RealtimeEvent::SessionRevoked { reason } => {
                // The revoked provider session is fenced for both hubs.
                // Reauthenticate before reconnecting; the transport
                // will not retry with the revoked token meanwhile.
                tracing::warn!(?reason, "the provider revoked this session");
                client.authenticate().await?;
            }
            RealtimeEvent::AuthTokenRefused => {
                // Recovery reconnects by itself with the new token.
                // A real application limits how often it logs in here, because
                // a hub that also refuses the new token sends this again. It
                // delays a login rather than skip it: the event is not
                // repeated while the hub keeps refusing the same token.
                tracing::warn!("the hub refused the login");
                client.authenticate().await?;
            }
            RealtimeEvent::ClosedAfterHandshake => {
                // The hub accepts connections and closes them straight away, so
                // no account rows arrive. Recovery keeps trying. An
                // invalid login is one known cause: a real application may log
                // in again here, with the same limit as above.
                tracing::warn!("the user hub cannot be used for now");
            }
            RealtimeEvent::TransportGap => {
                // Mark downstream state stale and start reconciliation.
                tracing::warn!("real-time continuity lost; application recovery required");
            }
            _ => {}
        }
    }

    realtime.disconnect().await?;
    Ok(())
}
