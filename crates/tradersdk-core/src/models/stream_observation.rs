//! Opt-in ordered observations at the adapter boundary, not coverage proof.
use super::MarketDataEvent;
use serde::{Deserialize, Serialize};

/// One adapter-observed event. Attempt ID changes for each connection attempt.
/// Sequence is per attempt, starts at one, and includes both data and observations.
/// Timestamp is a lossless decimal nanosecond string sampled at the observation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ObservedMarketDataEvent {
    pub attempt_id: String,
    pub sequence: u64,
    pub observed_ns: String,
    pub payload: StreamObservation,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum StreamObservation {
    ConnectAttempt,
    Connected,
    ConnectFailed,
    SubscriptionSent {
        request_id: String,
        topics: Vec<String>,
    },
    /// A correlated request-level response, not a per-topic coverage certificate.
    SubscriptionResponse {
        request_id: String,
        topics: Vec<String>,
        success: bool,
    },
    UncorrelatedSubscriptionResponse,
    TradeParseRejected {
        topic: String,
    },
    MalformedText,
    Disconnected {
        reason: String,
    },
    Data(MarketDataEvent),
}
