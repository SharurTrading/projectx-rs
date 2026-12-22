// SPDX-FileCopyrightText: 2026 Kevin Monaghan
// SPDX-License-Identifier: MIT-0

//! `SignalR` frame decoding and invocation encoding with exact provider tokens.

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, value::RawValue};
use tokio_tungstenite::tungstenite::Message;

use crate::ContractId;

use super::error::RealtimeError;

pub(super) const SIGNALR_TERMINATOR: char = '\u{001e}';

/// Provider notice sent to a Market Hub connection whose market-data
/// stream another API-key session has taken over.
pub(super) const MARKET_DATA_REPLACED_TARGET: &str = "GatewayMarketDataReplaced";
/// Provider notice sent when the session behind the connection is revoked.
pub(super) const SESSION_REVOKED_TARGET: &str = "GatewayLogout";
/// The provider's published `MarketDataSessionReplaced` subscribe code.
pub(super) const MARKET_DATA_SESSION_REPLACED_CODE: i64 = 4;
/// Market Hub target subscribing to contract trades.
pub(super) const SUBSCRIBE_CONTRACT_TRADES_TARGET: &str = "SubscribeContractTrades";
/// Market Hub target subscribing to contract quotes.
pub(super) const SUBSCRIBE_CONTRACT_QUOTES_TARGET: &str = "SubscribeContractQuotes";
/// Market Hub target subscribing to contract market depth.
pub(super) const SUBSCRIBE_CONTRACT_DEPTH_TARGET: &str = "SubscribeContractMarketDepth";
/// User Hub target subscribing to every account of the login.
pub(super) const SUBSCRIBE_ACCOUNTS_TARGET: &str = "SubscribeAccounts";
/// User Hub target subscribing to one account's orders.
pub(super) const SUBSCRIBE_ORDERS_TARGET: &str = "SubscribeOrders";
/// User Hub target subscribing to one account's positions.
pub(super) const SUBSCRIBE_POSITIONS_TARGET: &str = "SubscribePositions";
/// User Hub target subscribing to one account's trades.
pub(super) const SUBSCRIBE_TRADES_TARGET: &str = "SubscribeTrades";
/// Subscribe targets, whose numeric completion result is zero only when the
/// provider accepted the subscription.
pub(super) const SUBSCRIBE_TARGETS: [&str; 7] = [
    SUBSCRIBE_CONTRACT_TRADES_TARGET,
    SUBSCRIBE_CONTRACT_QUOTES_TARGET,
    SUBSCRIBE_CONTRACT_DEPTH_TARGET,
    SUBSCRIBE_ACCOUNTS_TARGET,
    SUBSCRIBE_ORDERS_TARGET,
    SUBSCRIBE_POSITIONS_TARGET,
    SUBSCRIBE_TRADES_TARGET,
];

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct OutboundInvocation<'a> {
    #[serde(rename = "type")]
    message_type: u8,
    invocation_id: &'a str,
    target: &'a str,
    arguments: &'a [Value],
}

/// A borrowed record header; payloads stay raw until the owning arm decodes them.
#[derive(Deserialize)]
pub(super) struct SignalRFrame<'a> {
    #[serde(rename = "type", borrow)]
    message_type: Option<&'a RawValue>,
    #[serde(borrow)]
    target: Option<&'a RawValue>,
    #[serde(borrow)]
    arguments: Option<&'a RawValue>,
}

impl SignalRFrame<'_> {
    pub(super) fn message_type(&self) -> Result<u64, RealtimeError> {
        let raw = self
            .message_type
            .ok_or(RealtimeError::Protocol("message type is missing"))?;
        serde_json::from_str(raw.get())
            .map_err(|_| RealtimeError::Protocol("message type was not an unsigned integer"))
    }

    /// Decodes the invocation target without interpreting the arguments,
    /// so provider notices with an unpublished argument shape can still
    /// be recognized by name.
    pub(super) fn target(&self) -> Result<Option<String>, RealtimeError> {
        self.target
            .map(|raw| serde_json::from_str(raw.get()).map_err(RealtimeError::Decode))
            .transpose()
    }

    /// The first argument when it is text. A notice's argument shape is
    /// unpublished, so any other shape offers no words rather than an error.
    pub(super) fn first_text_argument(&self) -> Option<String> {
        let arguments: Vec<&RawValue> = serde_json::from_str(self.arguments?.get()).ok()?;
        serde_json::from_str(arguments.first()?.get()).ok()
    }
}

/// A decoded `SignalR` invocation frame with exact provider JSON tokens.
/// Equality compares the target, contract identifier, and exact payload text.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct SignalRInvocation {
    target: String,
    contract_id: Option<ContractId>,
    payload: Box<RawValue>,
}

impl PartialEq for SignalRInvocation {
    fn eq(&self, other: &Self) -> bool {
        self.target == other.target
            && self.contract_id == other.contract_id
            && self.payload.get() == other.payload.get()
    }
}

impl SignalRInvocation {
    /// Decodes a type-1 `SignalR` invocation from an in-memory JSON value.
    ///
    /// Other unsigned message types return `Ok(None)`. Missing or malformed
    /// types are errors. Precision already lost when building the value cannot
    /// be recovered; prefer [`Self::from_json`] for provider records.
    ///
    /// # Errors
    /// Returns an error for an invalid type-1 target, contract, or argument list,
    /// or when the value cannot be serialized.
    pub fn from_value(value: &Value) -> Result<Option<Self>, RealtimeError> {
        value
            .get("type")
            .ok_or(RealtimeError::Protocol("message type is missing"))?
            .as_u64()
            .ok_or(RealtimeError::Protocol(
                "message type was not an unsigned integer",
            ))?;
        let raw = serde_json::value::to_raw_value(value).map_err(RealtimeError::Decode)?;
        Self::from_json(raw.get())
    }

    /// Decodes a type-1 `SignalR` invocation directly from its JSON record.
    ///
    /// The original payload is retained without converting its numbers to
    /// floating point. Other unsigned message types return `Ok(None)`.
    ///
    /// # Errors
    /// Returns an error when the record is malformed or has an invalid target,
    /// contract identifier, or payload argument list.
    pub fn from_json(json: &str) -> Result<Option<Self>, RealtimeError> {
        let frame = serde_json::from_str(json).map_err(RealtimeError::Decode)?;
        Self::from_frame(&frame)
    }

    pub(super) fn from_frame(frame: &SignalRFrame<'_>) -> Result<Option<Self>, RealtimeError> {
        if frame.message_type()? != 1 {
            return Ok(None);
        }
        Self::from_frame_with_target(frame, frame.target()?)
    }

    /// Decodes a type-1 frame whose target the caller already decoded,
    /// so the record hot path decodes the target exactly once. Callers
    /// must pass the frame for a type-1 record.
    pub(super) fn from_frame_with_target(
        frame: &SignalRFrame<'_>,
        target: Option<String>,
    ) -> Result<Option<Self>, RealtimeError> {
        let target = target.ok_or(RealtimeError::Protocol("invocation target is missing"))?;
        let arguments = frame
            .arguments
            .ok_or(RealtimeError::Protocol("invocation arguments are missing"))?;
        let arguments: Vec<&RawValue> =
            serde_json::from_str(arguments.get()).map_err(RealtimeError::Decode)?;
        let (contract_id, payload) = match arguments.as_slice() {
            [payload] => (None, *payload),
            [contract, payload] => {
                let contract: String = serde_json::from_str(contract.get()).map_err(|_| {
                    RealtimeError::Protocol("market contract identifier was not a string")
                })?;
                let contract_id = ContractId::new(contract)
                    .map_err(|_| RealtimeError::Protocol("contract identifier is invalid"))?;
                (Some(contract_id), *payload)
            }
            [] => return Err(RealtimeError::Protocol("invocation payload is missing")),
            _ => {
                return Err(RealtimeError::Protocol(
                    "invocation contained too many arguments",
                ));
            }
        };
        Ok(Some(Self {
            target,
            contract_id,
            payload: payload.to_owned(),
        }))
    }

    /// Returns the provider invocation target.
    #[must_use]
    pub fn target(&self) -> &str {
        &self.target
    }

    /// Returns the market contract argument, when supplied.
    #[must_use]
    pub fn contract_id(&self) -> Option<&ContractId> {
        self.contract_id.as_ref()
    }

    /// Returns the exact provider payload. [`RawValue::get`] exposes its JSON text.
    #[must_use]
    pub fn payload(&self) -> &RawValue {
        &self.payload
    }

    /// Returns the exact event entity, unwrapping an object or array in `data`.
    ///
    /// # Errors
    /// Returns an error if the raw object cannot be decoded as a data envelope.
    pub fn entity(&self) -> Result<&RawValue, RealtimeError> {
        #[derive(Deserialize)]
        struct Envelope<'a> {
            #[serde(borrow)]
            data: Option<&'a RawValue>,
        }
        if self.payload.get().starts_with('{') {
            let envelope: Envelope<'_> =
                serde_json::from_str(self.payload.get()).map_err(RealtimeError::Decode)?;
            if let Some(data) = envelope.data
                && (data.get().starts_with('{') || data.get().starts_with('['))
            {
                return Ok(data);
            }
        }
        Ok(&self.payload)
    }

    /// Deserializes the event entity into a provider model using exact tokens.
    ///
    /// # Errors
    /// Returns an error when the provider payload does not match `T`.
    pub fn decode<T>(&self) -> Result<T, RealtimeError>
    where
        T: DeserializeOwned,
    {
        serde_json::from_str(self.entity()?.get()).map_err(RealtimeError::Decode)
    }

    /// Deserializes a single entity or every non-null entry in an entity array.
    ///
    /// Each entry is decoded independently so one malformed provider record
    /// does not hide other records. `ProjectX` null padding is omitted.
    #[must_use]
    pub fn decode_batch<T>(&self) -> Vec<Result<T, RealtimeError>>
    where
        T: DeserializeOwned,
    {
        let entity = match self.entity() {
            Ok(entity) => entity,
            Err(error) => return vec![Err(error)],
        };
        if !entity.get().starts_with('[') {
            return vec![serde_json::from_str(entity.get()).map_err(RealtimeError::Decode)];
        }
        let values = match serde_json::from_str::<Vec<&RawValue>>(entity.get()) {
            Ok(values) => values,
            Err(error) => return vec![Err(RealtimeError::Decode(error))],
        };
        values
            .into_iter()
            .filter(|value| value.get() != "null")
            .map(|value| serde_json::from_str(value.get()).map_err(RealtimeError::Decode))
            .collect()
    }
}

pub(super) fn encode_invocation(
    invocation_id: &str,
    target: &str,
    arguments: &[Value],
) -> Result<Message, RealtimeError> {
    let payload = OutboundInvocation {
        message_type: 1,
        invocation_id,
        target,
        arguments,
    };
    let mut text = serde_json::to_string(&payload).map_err(RealtimeError::Encode)?;
    text.push(SIGNALR_TERMINATOR);
    Ok(Message::Text(text.into()))
}

/// How a type-3 completion frame settled its invocation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum CompletionOutcome {
    /// No error and no numeric result: the invocation succeeded.
    Succeeded,
    /// The provider sent a string `error`.
    Rejected,
    /// The provider returned an integer `result` code, which the
    /// invocation's owner interprets for subscribe targets. Every other
    /// result shape keeps the succeeded treatment.
    NumericResult(i64),
}

pub(super) fn completion(value: &Value) -> Result<(&str, CompletionOutcome), RealtimeError> {
    let object = value
        .as_object()
        .ok_or(RealtimeError::Protocol("completion was not an object"))?;
    let invocation_id =
        object
            .get("invocationId")
            .and_then(Value::as_str)
            .ok_or(RealtimeError::Protocol(
                "completion invocationId was not a string",
            ))?;
    if object.contains_key("error") && object.contains_key("result") {
        return Err(RealtimeError::Protocol(
            "completion contained both error and result",
        ));
    }
    let outcome = match object.get("error") {
        Some(Value::String(_)) => CompletionOutcome::Rejected,
        Some(_) => {
            return Err(RealtimeError::Protocol("completion error was not a string"));
        }
        None => match object.get("result").and_then(Value::as_i64) {
            Some(code) => CompletionOutcome::NumericResult(code),
            None => CompletionOutcome::Succeeded,
        },
    };
    Ok((invocation_id, outcome))
}
