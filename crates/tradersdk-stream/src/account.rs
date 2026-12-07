//! Account balance and Stream charges from auth.marketmaker.cc.
//!
//! The server bill is the source of truth. It is computed by MarketMaker Payments
//! from the broker's subscription state; the local [`crate::Meter`] shows the same
//! formula live for one process.
//!
//! These endpoints take a session token (Bearer JWT). API keys (`mk_live_`) are
//! accepted on `/me` once auth-service ships the API-key read scope (Stream build
//! order step 2).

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

    /// Stream charges among the last ledger entries (`GET /api/v1/me/ledger`).
    pub async fn stream_charges(&self) -> anyhow::Result<Vec<LedgerEntry>> {
        let l: Ledger = self.get("/api/v1/me/ledger").await?.json().await?;
        Ok(l.ledger
            .into_iter()
            .filter(|e| e.service.as_deref() == Some("stream"))
            .collect())
    }
}
