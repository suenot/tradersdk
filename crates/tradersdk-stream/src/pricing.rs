//! Stream prices and the local meter.
//!
//! Price version v1 (launch prices, stream.marketmaker.cc): a trade or ticker channel
//! has weight 1, an order book channel weight 5; one weight costs $0.02 per channel
//! month (730 hours), counted by the time the channel is open. At most $19 per account
//! a month; a month under $1 is not charged. Connecting and traffic are free.
//!
//! The account's bill is computed by MarketMaker Payments from the broker's
//! subscription state. The [`Meter`] here computes the same formula for the channels
//! this process opened, so a bot sees what it costs while it runs, with no request.

use crate::envelope::Kind;
use chrono::{Datelike, TimeZone, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Mutex;

/// One price version.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct PriceVersion {
    pub id: &'static str,
    pub usd_per_weight_month: f64,
    pub hours_per_month: f64,
    pub cap_usd_month: f64,
    pub min_charge_usd_month: f64,
}

/// Launch prices.
pub const PRICE_V1: PriceVersion = PriceVersion {
    id: "v1",
    usd_per_weight_month: 0.02,
    hours_per_month: 730.0,
    cap_usd_month: 19.0,
    min_charge_usd_month: 1.0,
};

/// Canonical channel: what is billed. The same channel opened twice counts once.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Channel {
    pub venue: String,
    pub market: String,
    pub symbol: String,
    pub kind: Kind,
}

impl Channel {
    pub fn new(venue: &str, market: &str, symbol: &str, kind: Kind) -> Self {
        Self {
            venue: venue.into(),
            market: market.into(),
            symbol: symbol.into(),
            kind,
        }
    }

    /// Billing weight. Status messages are free.
    pub fn weight(&self) -> u32 {
        match self.kind {
            Kind::Trade | Kind::Ticker => 1,
            Kind::Book => 5,
            Kind::Status => 0,
        }
    }
}

impl PriceVersion {
    /// Price of one channel for a whole month.
    pub fn channel_month(&self, c: &Channel) -> f64 {
        c.weight() as f64 * self.usd_per_weight_month
    }

    /// Price of one channel for one hour.
    pub fn channel_hour(&self, c: &Channel) -> f64 {
        self.channel_month(c) / self.hours_per_month
    }

    /// What the account pays for a month given the uncapped sum: cap and floor applied.
    pub fn charge(&self, uncapped_usd: f64) -> f64 {
        if uncapped_usd < self.min_charge_usd_month {
            0.0
        } else {
            uncapped_usd.min(self.cap_usd_month)
        }
    }

    /// Monthly price of a set of channels kept open all month.
    pub fn estimate_month<'a>(&self, channels: impl IntoIterator<Item = &'a Channel>) -> f64 {
        let mut seen = std::collections::BTreeSet::new();
        let sum = channels
            .into_iter()
            .filter(|c| seen.insert(*c))
            .map(|c| self.channel_month(c))
            .sum();
        self.charge(sum)
    }
}

/// What this process's open channels cost this UTC month.
#[derive(Debug, Clone, Serialize)]
pub struct Bill {
    pub price_version: &'static str,
    pub month_start_us: i64,
    pub now_us: i64,
    /// Channels open now.
    pub open: Vec<Channel>,
    /// Cost of the open channels per hour.
    pub usd_per_hour: f64,
    /// Accrued this month, before cap and floor.
    pub accrued_usd: f64,
    /// Accrued plus the open channels kept open to the month end, cap and floor applied.
    pub projected_month_usd: f64,
}

#[derive(Default)]
struct State {
    /// Channel -> (open handles, opened at µs).
    open: HashMap<Channel, (u32, i64)>,
    /// Closed intervals: (price per hour, start µs, end µs).
    closed: Vec<(f64, i64, i64)>,
}

/// Local meter of the channels this process keeps open.
pub struct Meter {
    price: PriceVersion,
    state: Mutex<State>,
}

const HOUR_US: f64 = 3_600_000_000.0;

fn now_us() -> i64 {
    Utc::now().timestamp_micros()
}

fn month_bounds(now_us: i64) -> (i64, i64) {
    let now = Utc
        .timestamp_micros(now_us)
        .single()
        .unwrap_or_else(Utc::now);
    let start = Utc
        .with_ymd_and_hms(now.year(), now.month(), 1, 0, 0, 0)
        .unwrap();
    let (y, m) = if now.month() == 12 {
        (now.year() + 1, 1)
    } else {
        (now.year(), now.month() + 1)
    };
    let end = Utc.with_ymd_and_hms(y, m, 1, 0, 0, 0).unwrap();
    (start.timestamp_micros(), end.timestamp_micros())
}

impl Meter {
    pub fn new(price: PriceVersion) -> Self {
        Self {
            price,
            state: Mutex::new(State::default()),
        }
    }

    pub fn price(&self) -> PriceVersion {
        self.price
    }

    /// A subscription to `c` started.
    pub fn open(&self, c: &Channel) {
        self.open_at(c, now_us())
    }

    /// A subscription to `c` ended.
    pub fn close(&self, c: &Channel) {
        self.close_at(c, now_us())
    }

    pub fn bill(&self) -> Bill {
        self.bill_at(now_us())
    }

    pub fn open_at(&self, c: &Channel, at_us: i64) {
        let mut s = self.state.lock().unwrap();
        s.open.entry(c.clone()).or_insert((0, at_us)).0 += 1;
    }

    pub fn close_at(&self, c: &Channel, at_us: i64) {
        let mut s = self.state.lock().unwrap();
        let Some((n, since)) = s.open.get_mut(c) else {
            return;
        };
        *n -= 1;
        if *n == 0 {
            let since = *since;
            s.open.remove(c);
            let rate = self.price.channel_hour(c);
            s.closed.push((rate, since, at_us));
        }
    }

    pub fn bill_at(&self, now: i64) -> Bill {
        let (start, end) = month_bounds(now);
        let mut s = self.state.lock().unwrap();
        s.closed.retain(|&(_, _, to)| to > start);
        let cost = |rate: f64, from: i64, to: i64| {
            rate * ((to.min(now) - from.max(start)).max(0) as f64) / HOUR_US
        };
        let mut accrued: f64 = s.closed.iter().map(|&(r, f, t)| cost(r, f, t)).sum();
        let mut usd_per_hour = 0.0;
        let mut open: Vec<Channel> = Vec::new();
        for (c, &(_, since)) in &s.open {
            let rate = self.price.channel_hour(c);
            accrued += cost(rate, since, now);
            usd_per_hour += rate;
            open.push(c.clone());
        }
        open.sort();
        let left_h = (end - now).max(0) as f64 / HOUR_US;
        Bill {
            price_version: self.price.id,
            month_start_us: start,
            now_us: now,
            open,
            usd_per_hour,
            accrued_usd: accrued,
            projected_month_usd: self.price.charge(accrued + usd_per_hour * left_h),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ch(venue: &str, sym: &str, kind: Kind) -> Channel {
        Channel::new(venue, "spot", sym, kind)
    }

    #[test]
    fn site_example_two_exchanges_ten_pairs() {
        // stream.marketmaker.cc calculator: 2 exchanges x 10 pairs, trades and books = $2.40.
        let mut cs = Vec::new();
        for v in ["binance", "bybit"] {
            for i in 0..10 {
                let s = format!("P{i}USDT");
                cs.push(ch(v, &s, Kind::Trade));
                cs.push(ch(v, &s, Kind::Book));
            }
        }
        assert!((PRICE_V1.estimate_month(&cs) - 2.40).abs() < 1e-9);
        cs.extend(cs.clone());
        assert!(
            (PRICE_V1.estimate_month(&cs) - 2.40).abs() < 1e-9,
            "duplicates count once"
        );
    }

    #[test]
    fn cap_and_floor() {
        let few = vec![ch("binance", "BTCUSDT", Kind::Book)];
        assert_eq!(PRICE_V1.estimate_month(&few), 0.0);
        let many: Vec<_> = (0..1000)
            .map(|i| ch("binance", &format!("S{i}"), Kind::Book))
            .collect();
        assert_eq!(PRICE_V1.estimate_month(&many), 19.0);
    }

    #[test]
    fn meter_counts_time_once_per_channel() {
        let m = Meter::new(PRICE_V1);
        let (start, _) = month_bounds(Utc::now().timestamp_micros());
        let book = ch("binance", "BTCUSDT", Kind::Book);
        let h = HOUR_US as i64;
        m.open_at(&book, start + h);
        m.open_at(&book, start + h); // second handle on the same channel
        m.close_at(&book, start + 2 * h); // one handle left: still open
        let b = m.bill_at(start + 11 * h);
        assert_eq!(b.open, vec![book.clone()]);
        let per_hour = 0.10 / 730.0;
        assert!((b.accrued_usd - 10.0 * per_hour).abs() < 1e-12);
        assert!((b.usd_per_hour - per_hour).abs() < 1e-12);
        m.close_at(&book, start + 11 * h);
        let b = m.bill_at(start + 21 * h);
        assert!(b.open.is_empty());
        assert!((b.accrued_usd - 10.0 * per_hour).abs() < 1e-12);
        assert_eq!(b.projected_month_usd, 0.0, "under $1 is not charged");
    }

    #[test]
    fn time_before_the_month_is_not_counted() {
        let m = Meter::new(PRICE_V1);
        let (start, _) = month_bounds(Utc::now().timestamp_micros());
        let t = ch("binance", "BTCUSDT", Kind::Trade);
        let h = HOUR_US as i64;
        m.open_at(&t, start - 100 * h);
        let b = m.bill_at(start + 73 * h);
        assert!((b.accrued_usd - 73.0 * 0.02 / 730.0).abs() < 1e-12);
    }
}
