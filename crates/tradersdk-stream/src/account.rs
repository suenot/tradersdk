//! Account balance and Stream charges from auth.marketmaker.cc.
//!
//! The server bill is the source of truth. It is computed by MarketMaker Payments
//! from the broker's subscription state; the local [`crate::Meter`] shows the same
//! formula live for one process.
//!
//! The token is a session JWT or an API key (`mk_live_`, auth-service 1.13.0+).
//! A key scoped to `stream` reads the balance and only Stream ledger entries and
//! usage; a key with the `account:read` scope reads the whole account. Both are
//! read only: a key cannot move money.

use serde::{Deserialize, Serialize};

pub const DEFAULT_BASE: &str = "https://auth.marketmaker.cc";

/// One movement of the MM balance.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LedgerEntry {
    pub id: String,
    /// Signed MM amount as a decimal string.
    pub delta: String,
    pub reason: String,
    pub service: Option<String>,
    pub note: Option<String>,
    pub created_at: String,
}

#[derive(Deserialize)]
struct Ledger {
    ledger: Vec<LedgerEntry>,
}

/// Metered usage of one operation in one UTC month (`GET /api/v1/me/usage`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UsageRow {
    pub service: String,
    /// For Stream: `stream.market.trade`, `.ticker`, `.book`, `.status`, `.snapshot`.
    pub operation_code: String,
    pub events: i64,
    /// Distinct Stream sessions (one per connection and channel).
    pub sessions: i64,
    /// Active subscription time, microseconds.
    pub active_us: i64,
    /// MM amounts as decimal strings.
    pub rated_mm: String,
    pub charged_mm: String,
    pub debt_mm: String,
    pub price_version: Option<i64>,
    pub last_event_us: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UsageTotals {
    pub charged_mm: String,
    pub debt_mm: String,
}

/// One month of usage: rows per service and operation plus totals.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Usage {
    /// `YYYY-MM`, UTC.
    pub month: String,
    pub from_us: i64,
    pub to_us: i64,
    pub usage: Vec<UsageRow>,
    pub totals: UsageTotals,
}

pub struct Account {
    http: reqwest::Client,
    base: String,
    token: String,
}

impl Account {
    pub fn new(token: &str) -> Self {
        Self::with_base(DEFAULT_BASE, token)
    }

    pub fn with_base(base: &str, token: &str) -> Self {
        Self {
            http: reqwest::Client::new(),
            base: base.trim_end_matches('/').to_string(),
            token: token.to_string(),
        }
    }

    async fn get(&self, path: &str) -> anyhow::Result<reqwest::Response> {
        let r = self
            .http
            .get(format!("{}{path}", self.base))
            .bearer_auth(&self.token)
            .send()
            .await?;
        if !r.status().is_success() {
            anyhow::bail!("{path}: HTTP {}", r.status());
        }
        Ok(r)
    }

    /// MM balance as auth-service reports it (`GET /api/v1/me/balance`).
    pub async fn balance(&self) -> anyhow::Result<serde_json::Value> {
        Ok(self.get("/api/v1/me/balance").await?.json().await?)
    }

    /// Stream usage for a UTC month `YYYY-MM` (`None` = the current month):
    /// events, sessions, active time, rated and charged MM per operation.
    pub async fn usage(&self, month: Option<&str>) -> anyhow::Result<Usage> {
        let mut path = String::from("/api/v1/me/usage?service=stream");
        if let Some(m) = month {
            path.push_str("&month=");
            path.push_str(m);
        }
        Ok(self.get(&path).await?.json().await?)
    }

    /// Stream charges among the last ledger entries (`GET /api/v1/me/ledger`).
    pub async fn stream_charges(&self) -> anyhow::Result<Vec<LedgerEntry>> {
        let l: Ledger = self.get("/api/v1/me/ledger").await?.json().await?;
        Ok(l.ledger
            .into_iter()
            .filter(|e| e.service.as_deref() == Some("stream"))
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn usage_parses_auth_service_reply() {
        let body = r#"{"month":"2026-12","from_us":1796083200000000,"to_us":1798761600000000,
            "totals":{"charged_mm":"0.5","debt_mm":"0"},
            "usage":[{"service":"stream","operation_code":"stream.market.book","events":3,
            "sessions":1,"active_us":180000000,"rated_mm":"0.5","charged_mm":"0.5",
            "debt_mm":"0","price_version":1,"last_event_us":1796090000000000}]}"#;
        let u: Usage = serde_json::from_str(body).unwrap();
        assert_eq!(u.usage[0].operation_code, "stream.market.book");
        assert_eq!(u.usage[0].active_us, 180_000_000);
        assert_eq!(u.totals.charged_mm, "0.5");
    }
}
