//! The calls, each listed once.

use std::sync::Arc;
use tradersdk_core::exchange::{
    Balances, Candle, Capability, EditAck, Exchange, Fill, FundingRate, OpenInterest, Order,
    Position, PositionMode, PublicTrade, Ticker,
};
use tradersdk_core::ExchangeResult;

use crate::params::*;
use crate::wire;
use crate::{invalid_request, json, parse};

/// A call of the library.
#[derive(Debug, Clone, Copy)]
pub struct MethodInfo {
    /// Its name.
    pub name: &'static str,
    /// What it does.
    pub doc: &'static str,
    /// Whether it changes something at the exchange. Such a call runs to its end
    /// even when nobody waits for it any more.
    pub writes: bool,
    /// What the exchange must support for it. `None` when every one has it.
    pub capability: Option<Capability>,
}

macro_rules! writes {
    (read) => {
        false
    };
    (write) => {
        true
    };
}

macro_rules! capability {
    () => {
        None
    };
    ($name:ident) => {
        Some(Capability::$name)
    };
}

/// Lists the calls, runs them and describes their parameters and answers.
macro_rules! methods {
    ($(
        $(#[doc = $doc:literal])+
        $kind:ident $name:ident [$($capability:ident)?]
        |$exchange:ident, $type:ident { $($field:ident),* }| -> $returns:ty $body:block
    )*) => {
        /// Every call of [`Client::call`](crate::Client::call).
        pub const METHODS: &[MethodInfo] = &[$(MethodInfo {
            name: stringify!($name),
            doc: concat!($($doc, "\n"),+),
            writes: writes!($kind),
            capability: capability!($($capability)?),
        }),*];

        /// Read the parameters, make the call and write its answer.
        pub(crate) async fn run(
            exchange: Arc<dyn Exchange>,
            method: &'static str,
            params: String,
        ) -> ExchangeResult<String> {
            match method {
                $(stringify!($name) => {
                    let $type { $($field),* } = parse(exchange.name(), method, &params)?;
                    let $exchange = exchange.as_ref();
                    let answer: $returns = $body;
                    Ok(json(&answer))
                })*
                _ => Err(invalid_request(exchange.name(), format!("there is no call {method}"))),
            }
        }

        /// Parameters and answer of every call, in the order of [`METHODS`].
        #[cfg(feature = "contract")]
        pub(crate) fn schemas(
            types: &mut schemars::gen::SchemaGenerator,
        ) -> Vec<(schemars::schema::Schema, schemars::schema::Schema)> {
            use schemars::JsonSchema;
            vec![$(($type::json_schema(types), types.subschema_for::<$returns>())),*]
        }
    };
}

methods! {
    /// Clock of the exchange, in microseconds.
    read server_time [ServerTime]
    |exchange, NoParams {}| -> i64 { exchange.server_time_us().await? }

    /// Reach the exchange with a public request. Returns its clock in
    /// microseconds, or null where the answer has no time.
    read ping []
    |exchange, NoParams {}| -> Option<i64> { exchange.ping().await? }

    /// All instruments of this market, at most an hour old.
    read instruments []
    |exchange, NoParams {}| -> Vec<wire::Instrument> {
        let book = exchange.instruments().await?;
        book.all().iter().map(|instrument| instrument.as_ref().into()).collect()
    }

    /// One instrument, by its unified symbol or the symbol of the exchange.
    read instrument []
    |exchange, SymbolParams { symbol }| -> wire::Instrument {
        exchange.instrument(&symbol).await?.as_ref().into()
    }

    /// Prices and 24-hour statistics.
    read ticker [Ticker]
    |exchange, SymbolParams { symbol }| -> Ticker {
        exchange.ticker(&symbol).await?
    }

    /// The best bid and ask with the fastest request that has them, and whatever
    /// else it brings.
    read best_prices [Ticker]
    |exchange, SymbolParams { symbol }| -> Ticker {
        exchange.best_prices(&symbol).await?
    }

    /// The best levels of the order book.
    read order_book [OrderBook]
    |exchange, OrderBookParams { symbol, depth }| -> wire::OrderBook {
        exchange.order_book(&symbol, depth).await?.into()
    }

    /// Candles, oldest first.
    read candles [Candles]
    |exchange, CandlesParams { symbol, interval, since_us, limit }| -> Vec<Candle> {
        exchange.candles(&symbol, interval, since_us, limit).await?
    }

    /// Last trades, oldest first.
    read public_trades [PublicTrades]
    |exchange, TradesParams { symbol, limit }| -> Vec<PublicTrade> {
        exchange.public_trades(&symbol, limit).await?
    }

    /// Next funding payment.
    read funding_rate [FundingRate]
    |exchange, SymbolParams { symbol }| -> FundingRate {
        exchange.funding_rate(&symbol).await?
    }

    /// Past funding payments, oldest first.
    read funding_history [FundingHistory]
    |exchange, SymbolHistoryParams { symbol, since_us, limit }|
        -> Vec<FundingRate> {
        exchange.funding_history(&symbol, since_us, limit).await?
    }

    /// Open interest now.
    read open_interest [OpenInterest]
    |exchange, SymbolParams { symbol }| -> OpenInterest {
        exchange.open_interest(&symbol).await?
    }

    /// Past open interest, oldest first.
    read open_interest_history [OpenInterestHistory]
    |exchange, IntervalHistoryParams { symbol, interval, since_us, limit }|
        -> Vec<OpenInterest> {
        exchange.open_interest_history(&symbol, interval, since_us, limit).await?
    }

    /// Money of the account.
    read balances [Balances]
    |exchange, NoParams {}| -> Balances { exchange.balances().await? }

    /// Open positions of one symbol or of all.
    read positions [Positions]
    |exchange, MaybeSymbolParams { symbol }| -> Vec<Position> {
        exchange.positions(symbol.as_deref()).await?
    }

    /// Set the leverage of a symbol. No error when it already has this value.
    ///
    /// Where the order rules list the contract under `leverage`, the exchange may
    /// keep no such setting: it is then remembered for the next orders of this
    /// client only.
    write set_leverage [SetLeverage]
    |exchange, LeverageParams { symbol, leverage }| -> () {
        exchange.set_leverage(&symbol, leverage).await?
    }

    /// Set cross or isolated margin. No error when it is already set.
    write set_margin_mode [SetMarginMode]
    |exchange, MarginModeParams { symbol, margin_mode }| -> () {
        exchange.set_margin_mode(&symbol, margin_mode).await?
    }

    /// Whether the account holds one position in this symbol or two. Most
    /// exchanges have one mode for the whole account.
    read position_mode [PositionMode]
    |exchange, SymbolParams { symbol }| -> PositionMode {
        exchange.position_mode(&symbol).await?
    }

    /// Change the position mode, for this symbol or for the whole account where
    /// the exchange has one mode. No error when it is already set.
    write set_position_mode [PositionMode]
    |exchange, PositionModeParams { symbol, position_mode }| -> () {
        exchange.set_position_mode(&symbol, position_mode).await?
    }

    /// Open the connection that orders go over, and wait until it is ready.
    ///
    /// Call it once at the start. The connection stays open and comes back by
    /// itself. Without this call the first order opens it and goes over HTTP, and
    /// so does every order that finds it closed.
    read connect_orders [ConnectOrders]
    |exchange, NoParams {}| -> () { exchange.connect_orders().await? }

    /// Check and round an order without sending it.
    read prepare_order [PlaceOrder]
    |exchange, OrderParams { order }| -> wire::PreparedOrder {
        let order = order.into_core(exchange.name())?;
        exchange.prepare_order(&order).await?.into()
    }

    /// Place an order.
    ///
    /// The size is rounded down to the step of the instrument. A buy price is
    /// rounded down and a sell price up. A take profit and a stop loss go with the
    /// order where the exchange allows it. Elsewhere a market entry is followed by
    /// separate reduce-only orders, and the answer says what became of each; a
    /// limit entry with exits is refused there.
    ///
    /// After the error `outcome_unknown` the order may exist. Read it with
    /// `order` and the client id from the error before trying again.
    write place_order [PlaceOrder]
    |exchange, OrderParams { order }| -> wire::OrderAck {
        let order = order.into_core(exchange.name())?;
        exchange.place_order(&order).await?.into()
    }

    /// Change the size or the price of an open order.
    ///
    /// Use the ids of the answer from now on: some exchanges replace the order
    /// with a new one.
    write edit_order [EditOrder]
    |exchange, EditOrderParams { symbol, order_id, client_order_id, quantity, price }| -> EditAck {
        let id = crate::params::order_id(exchange.name(), order_id, client_order_id)?;
        exchange.edit_order(&symbol, &id, quantity, price).await?
    }

    /// Cancel an order. The error `order_not_found` when it is not open.
    write cancel_order [CancelOrder]
    |exchange, OrderIdParams { symbol, order_id, client_order_id }| -> () {
        let id = crate::params::order_id(exchange.name(), order_id, client_order_id)?;
        exchange.cancel_order(&symbol, &id).await?
    }

    /// Cancel all open orders of one symbol or of all.
    write cancel_all_orders [CancelAllOrders]
    |exchange, MaybeSymbolParams { symbol }| -> () {
        exchange.cancel_all_orders(symbol.as_deref()).await?
    }

    /// State of an order.
    read order [GetOrder]
    |exchange, OrderIdParams { symbol, order_id, client_order_id }| -> Order {
        let id = crate::params::order_id(exchange.name(), order_id, client_order_id)?;
        exchange.order(&symbol, &id).await?
    }

    /// Open orders of one symbol or of all.
    read open_orders [OpenOrders]
    |exchange, MaybeSymbolParams { symbol }| -> Vec<Order> {
        exchange.open_orders(symbol.as_deref()).await?
    }

    /// Finished orders, oldest first.
    read order_history [OrderHistory]
    |exchange, AccountHistoryParams { symbol, since_us, limit }|
        -> Vec<Order> {
        exchange.order_history(symbol.as_deref(), since_us, limit).await?
    }

    /// Executions, oldest first.
    read fills [Fills]
    |exchange, AccountHistoryParams { symbol, since_us, limit }|
        -> Vec<Fill> {
        exchange.fills(symbol.as_deref(), since_us, limit).await?
    }

    /// Close the position of a symbol at the market price: both sides of a hedged
    /// account, or only `side`.
    ///
    /// The error `position_not_found` when there is nothing to close.
    write close_position [PlaceOrder]
    |exchange, ClosePositionParams { symbol, side }|
        -> Vec<wire::ClosedPosition> {
        let closed = exchange.close_position(&symbol, side).await?;
        closed.into_iter().map(Into::into).collect()
    }

    /// Set the leverage and open a position worth margin times leverage at the
    /// market price.
    write open_position [PlaceOrder]
    |exchange, EntryParams { entry }| -> wire::OrderAck {
        exchange.open_position(&entry.into()).await?.into()
    }
}
