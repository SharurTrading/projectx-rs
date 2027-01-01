// SPDX-FileCopyrightText: 2026 Kevin Monaghan
// SPDX-License-Identifier: MIT-0

//! Connects to the market hub with replay and transport-gap recovery hooks.

use projectx_client::{Client, ContractId, Credentials, Hub, RealtimeEvent};

#[derive(Debug, thiserror::Error)]
#[error("the real-time event receiver was already claimed")]
struct ReceiverAlreadyClaimed;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::builder(Credentials::new("user", "api-key")?).build()?;
    client.authenticate().await?;

    let realtime = client.realtime(Hub::Market);
    let mut events = realtime
        .take_event_receiver()
        .ok_or(ReceiverAlreadyClaimed)?;
    realtime.connect().await?;

    let contract = ContractId::new("CON.F.US.MNQ.M26")?;
    realtime.subscribe_contract_trades(&contract).await?;

    while let Some(event) = events.recv().await {
        match event {
            RealtimeEvent::Reconnected => {
                // Replay the application's canonical subscription set.
                realtime.subscribe_contract_trades(&contract).await?;
            }
            RealtimeEvent::TransportGap => {
                // Mark downstream state stale and start snapshot/reconciliation.
                // The next event retains its place after this loss notification.
                tracing::warn!("real-time continuity lost; application recovery required");
            }
            RealtimeEvent::AuthTokenRefused => {
                // The login may no longer be valid. A real application logs in
                // again here, and limits how often. Recovery meanwhile keeps
                // trying the same token, in case the refusal was temporary.
                tracing::warn!("the hub refused the login");
            }
            RealtimeEvent::ClosedAfterHandshake => {
                // The hub accepts connections and closes them straight away.
                // Recovery keeps trying and sends `Reconnected` when one lasts.
                tracing::warn!("the hub cannot be used for now");
            }
            RealtimeEvent::MarketDataReplaced | RealtimeEvent::SessionRevoked { .. } => {
                // Neither reconnects by itself: another session holds the
                // stream, or the provider ended the login.
                break;
            }
            _ => {}
        }
    }

    realtime.disconnect().await?;
    Ok(())
}
