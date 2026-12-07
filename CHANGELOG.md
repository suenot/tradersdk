# Changelog

All notable changes to TraderSDK. Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/). Versions: [SemVer](https://semver.org/), single source `Cargo.toml` of the `tradersdk` package.

## [Unreleased]

## [0.2.0] - 2026-12-07
### Added
- `MarketDataStream` trait in `tradersdk-core`: continuous public trades and L2 book with reconnect, gap marking and resync from a snapshot; event types `MarketDataEvent`, `MarketDataSubscription`, `LocalBook`.
- Continuous trade and L2 book streams for Bybit and Gate.io (`services::market_stream`), with examples and reconnect and resync tests.
- Opt-in ordered transport observations (`ObservedMarketDataEvent`, `StreamObservation`) for Bybit, with bounded channel stalls and validated trade rows. Recorders and Stream use them to keep the exact order and timing of what the socket delivered.
### Changed
- The private sdktrader-rs line is merged here; this repository is now the only TraderSDK line.
- `cargo fmt` applied to `tradersdk-marketdata`.

## [0.1.0] - 2026-11-28
### Added
- `tradersdk-marketdata`: declarative all-tickers specs (118 markets) and trades and book capture specs, generic fetchers, probes.
### Changed
- Project renamed SDKTrader -> TraderSDK (2026-11-09).
- First public release (2026-07-27): twenty exchange crates behind one `ExchangeTrader` trait, Python bindings, fmt, clippy and tests in CI.
