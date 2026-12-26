//! What a package receives. The types that the library already writes as plain
//! JSON are used as they are; here are the ones with a shape of their own. The
//! field documentation goes into every package.

use rust_decimal::Decimal;
use serde::{Serialize, Serializer};
use tradersdk_core::exchange::{
    self as core, Amount, BookLevel, Capability, Exchange, Fill, InstrumentKind, MarketType, Order,
    OrderSide, OrderStatus, OrderType, PositionSide, PriceBand, TimeInForce, TriggerBy,
};
use tradersdk_core::models::{BookUpdateKind, TakerSide};
use tradersdk_core::{ErrorKind, ExchangeError};

/// An update number of an exchange. It can be above 2^53, so it is text.
fn sequence<S: Serializer>(number: &Option<u64>, to: S) -> Result<S::Ok, S::Error> {
    match number {
        Some(number) => to.collect_str(number),
        None => to.serialize_none(),
    }
}

/// An error of a call.
#[derive(Debug, Clone, Serialize)]
#[cfg_attr(feature = "contract", derive(schemars::JsonSchema))]
pub struct ErrorInfo {
    /// What went wrong.
    pub kind: ErrorKind,
    /// Name of the exchange, or `tradersdk` when no exchange is part of it.
    pub exchange: String,
    /// Code of the exchange.
    pub code: Option<String>,
    /// Text of the exchange or of the library.
    pub message: String,
    /// Your id of the order that the error is about. After `outcome_unknown`
    /// look the order up by it before you send another one.
    pub client_order_id: Option<String>,
    /// How long to wait before the next request.
    pub retry_after_us: Option<i64>,
    /// Whether the same call can work when it is repeated. Never true when an
    /// order may have been placed.
    pub retryable: bool,
}

impl From<&ExchangeError> for ErrorInfo {
    fn from(error: &ExchangeError) -> Self {
        let micros =
            |wait: std::time::Duration| i64::try_from(wait.as_micros()).unwrap_or(i64::MAX);
        Self {
            kind: error.kind(),
            exchange: error.exchange().to_owned(),
            code: error.code().map(str::to_owned),
            message: error.message().to_owned(),
            client_order_id: error.client_order_id().map(str::to_owned),
            retry_after_us: error.retry_after().map(micros),
            retryable: error.is_retryable(),
        }
    }
}

/// What an exchange can do.
#[derive(Debug, Clone, Serialize)]
#[cfg_attr(feature = "contract", derive(schemars::JsonSchema))]
pub struct ExchangeInfo {
    /// Name of the exchange.
    pub name: String,
    /// Spot or perpetual swaps.
    pub market_type: MarketType,
    /// The supported calls. The others are refused and send nothing.
    pub capabilities: Vec<Capability>,
    /// What an order can carry.
    pub order_rules: OrderRules,
}

impl ExchangeInfo {
    pub(crate) fn of(exchange: &dyn Exchange) -> Self {
        Self {
            name: exchange.name().to_owned(),
            market_type: exchange.market_type(),
            capabilities: exchange.capabilities().iter().collect(),
            order_rules: exchange.order_rules().into(),
        }
    }
}

/// What an order of an exchange can carry.
#[derive(Debug, Clone, Serialize)]
#[cfg_attr(feature = "contract", derive(schemars::JsonSchema))]
pub struct OrderRules {
    /// Order types.
    pub order_types: Vec<OrderType>,
    /// Lifetimes of a limit order.
    pub time_in_force: Vec<TimeInForce>,
    /// Prices that can set off a trigger. The first is taken when an order
    /// names none.
    pub trigger_by: Vec<TriggerBy>,
    /// Unit of a spot market buy.
    pub spot_market_buy: MarketUnit,
    /// Unit of a spot market sell.
    pub spot_market_sell: MarketUnit,
    /// Whether an order can be limited to reducing a position.
    pub reduce_only: bool,
    /// Whether an order can name the long or the short of a hedged account.
    pub position_side: bool,
    /// Whether an order can carry its take profit and stop loss.
    pub attached_exits: bool,
    /// Your ids of orders. Null when the exchange takes none: an order that
    /// names one is then refused.
    pub client_id: Option<ClientIdRule>,
    /// Contracts whose orders carry their leverage. Elsewhere an order that
    /// names one is refused.
    pub leverage: Vec<InstrumentKind>,
}

impl From<core::OrderRules> for OrderRules {
    fn from(rules: core::OrderRules) -> Self {
        Self {
            order_types: rules.order_types.to_vec(),
            time_in_force: rules.time_in_force.to_vec(),
            trigger_by: rules.trigger_by.to_vec(),
            spot_market_buy: rules.spot_market_buy.into(),
            spot_market_sell: rules.spot_market_sell.into(),
            reduce_only: rules.reduce_only,
            position_side: rules.position_side,
            attached_exits: rules.attached_exits,
            client_id: rules.client_id.map(Into::into),
            leverage: rules.leverage.to_vec(),
        }
    }
}

/// Unit in which an exchange takes the size of a spot market order. The library
/// converts at the best price.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "contract", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum MarketUnit {
    /// Base coins only.
    Base,
    /// Quote currency only.
    Quote,
    /// Both.
    Either,
}

impl From<core::MarketUnit> for MarketUnit {
    fn from(unit: core::MarketUnit) -> Self {
        match unit {
            core::MarketUnit::Base => Self::Base,
            core::MarketUnit::Quote => Self::Quote,
            core::MarketUnit::Either => Self::Either,
        }
    }
}

/// What your id of an order may look like.
#[derive(Debug, Clone, Serialize)]
#[cfg_attr(feature = "contract", derive(schemars::JsonSchema))]
pub struct ClientIdRule {
    /// Shape of the id.
    pub format: ClientIdFormat,
    /// Longest id, with the prefix.
    pub max_len: u32,
    /// Text every id starts with. It is added when it is missing.
    pub prefix: String,
}

impl From<core::ClientIdRule> for ClientIdRule {
    fn from(rule: core::ClientIdRule) -> Self {
        Self {
            format: rule.format.into(),
            max_len: u32::try_from(rule.max_len).unwrap_or(u32::MAX),
            prefix: rule.prefix.to_owned(),
        }
    }
}

/// Shape of your id of an order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "contract", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum ClientIdFormat {
    /// Letters and digits.
    Alphanumeric,
    /// Letters, digits, `-` and `_`.
    Dashed,
    /// Digits, a positive number that fits 63 bits.
    Digits,
    /// A UUID with dashes.
    Uuid,
    /// `0x` and 32 hexadecimal digits.
    Hex128,
}

impl From<core::ClientIdFormat> for ClientIdFormat {
    fn from(format: core::ClientIdFormat) -> Self {
        match format {
            core::ClientIdFormat::Alphanumeric => Self::Alphanumeric,
            core::ClientIdFormat::Dashed => Self::Dashed,
            core::ClientIdFormat::Digits => Self::Digits,
            core::ClientIdFormat::Uuid => Self::Uuid,
            core::ClientIdFormat::Hex128 => Self::Hex128,
        }
    }
}

/// An instrument and the rules of its orders.
#[derive(Debug, Clone, Serialize)]
#[cfg_attr(feature = "contract", derive(schemars::JsonSchema))]
pub struct Instrument {
    /// Unified symbol: `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
    pub symbol: String,
    /// Symbol of the exchange.
    pub native: String,
    /// Numeric or internal id, on exchanges that use one in requests.
    pub native_id: Option<String>,
    /// Base coin.
    pub base: String,
    /// Quote currency.
    pub quote: String,
    /// Settlement currency of a perpetual.
    pub settle: Option<String>,
    /// Spot or swap.
    pub market_type: MarketType,
    /// How sizes are counted.
    pub kind: InstrumentKind,
    /// Size of one contract, in the unit of sizes. 1 on spot.
    pub contract_size: Decimal,
    /// Accepted prices.
    pub price_rule: PriceRule,
    /// Sizes are multiples of this.
    pub qty_step: Decimal,
    /// Smallest size of an order.
    pub min_qty: Option<Decimal>,
    /// Largest size of a limit order.
    pub max_qty: Option<Decimal>,
    /// Largest size of a market order, when it differs from `max_qty`.
    pub max_market_qty: Option<Decimal>,
    /// Step of an amount given in the quote currency (spot market orders).
    pub quote_step: Decimal,
    /// Smallest value of an order in the quote currency.
    pub min_notional: Option<Decimal>,
    /// Highest leverage.
    pub max_leverage: Option<u32>,
    /// Whether the instrument trades normally. When it does not, only orders
    /// that reduce a position are sent.
    pub active: bool,
}

impl From<&core::Instrument> for Instrument {
    fn from(instrument: &core::Instrument) -> Self {
        let core::Instrument {
            symbol,
            native,
            native_id,
            base,
            quote,
            settle,
            market_type,
            kind,
            contract_size,
            price_rule,
            qty_step,
            min_qty,
            max_qty,
            max_market_qty,
            quote_step,
            min_notional,
            max_leverage,
            active,
        } = instrument.clone();
        Self {
            symbol,
            native,
            native_id,
            base,
            quote,
            settle,
            market_type,
            kind,
            contract_size,
            price_rule: price_rule.into(),
            qty_step,
            min_qty,
            max_qty,
            max_market_qty,
            quote_step,
            min_notional,
            max_leverage,
            active,
        }
    }
}

/// Which prices an instrument accepts.
#[derive(Debug, Clone, Serialize)]
#[cfg_attr(feature = "contract", derive(schemars::JsonSchema))]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum PriceRule {
    /// Multiples of one tick.
    Tick {
        /// The tick.
        tick: Decimal,
    },
    /// A number of significant digits. Whole numbers are always accepted.
    SignificantDigits {
        /// Significant digits.
        digits: u32,
        /// Most digits after the point.
        max_decimals: u32,
    },
    /// The tick depends on the price.
    Bands {
        /// Bands, from the lowest price up.
        bands: Vec<PriceBand>,
    },
}

impl From<core::PriceRule> for PriceRule {
    fn from(rule: core::PriceRule) -> Self {
        match rule {
            core::PriceRule::Tick(tick) => Self::Tick { tick },
            core::PriceRule::SignificantDigits {
                digits,
                max_decimals,
            } => Self::SignificantDigits {
                digits,
                max_decimals,
            },
            core::PriceRule::Bands(bands) => Self::Bands { bands },
        }
    }
}

/// Order book.
#[derive(Debug, Clone, Serialize)]
#[cfg_attr(feature = "contract", derive(schemars::JsonSchema))]
pub struct OrderBook {
    /// Unified symbol.
    pub symbol: String,
    /// Bids, highest first.
    pub bids: Vec<BookLevel>,
    /// Asks, lowest first.
    pub asks: Vec<BookLevel>,
    /// Update number of the exchange.
    #[serde(serialize_with = "sequence")]
    #[cfg_attr(
        feature = "contract",
        schemars(schema_with = "crate::contract::sequence")
    )]
    pub sequence: Option<u64>,
    /// Time of the snapshot.
    pub ts_us: Option<i64>,
}

impl From<core::OrderBook> for OrderBook {
    fn from(book: core::OrderBook) -> Self {
        Self {
            symbol: book.symbol,
            bids: book.bids,
            asks: book.asks,
            sequence: book.sequence,
            ts_us: book.ts_us,
        }
    }
}

/// An order after its checks and rounding. Nothing was sent.
#[derive(Debug, Clone, Serialize)]
#[cfg_attr(feature = "contract", derive(schemars::JsonSchema))]
pub struct PreparedOrder {
    /// Unified symbol.
    pub symbol: String,
    /// Buy or sell.
    pub side: OrderSide,
    /// Type.
    pub order_type: OrderType,
    /// Rounded size in coins. Null when the order is sent as a value.
    pub quantity: Option<Decimal>,
    /// Rounded value in the quote currency. Only for a spot market order.
    pub quote_quantity: Option<Decimal>,
    /// Rounded limit price. Present for limit types only.
    pub price: Option<Decimal>,
    /// Rounded trigger price. Present for stop and take profit types only.
    pub trigger_price: Option<Decimal>,
    /// Which price sets off the trigger.
    pub trigger_by: TriggerBy,
    /// How long the order lives.
    pub time_in_force: TimeInForce,
    /// Only reduce a position.
    pub reduce_only: bool,
    /// The position of a hedged account.
    pub position_side: Option<PositionSide>,
    /// Take profit.
    pub take_profit: Option<PreparedExit>,
    /// Stop loss.
    pub stop_loss: Option<PreparedExit>,
    /// Your id of the order.
    pub client_order_id: Option<String>,
    /// Leverage of this order.
    pub leverage: Option<u32>,
}

/// A take profit or a stop loss after rounding.
#[derive(Debug, Clone, Serialize)]
#[cfg_attr(feature = "contract", derive(schemars::JsonSchema))]
pub struct PreparedExit {
    /// Price that sets it off.
    pub trigger_price: Decimal,
    /// Limit price of the exit. Null to leave at the market price.
    pub order_price: Option<Decimal>,
    /// Which price is watched.
    pub trigger_by: TriggerBy,
}

impl From<core::PreparedExit> for PreparedExit {
    fn from(exit: core::PreparedExit) -> Self {
        Self {
            trigger_price: exit.trigger_price,
            order_price: exit.order_price,
            trigger_by: exit.trigger_by,
        }
    }
}

impl From<core::PreparedOrder> for PreparedOrder {
    fn from(order: core::PreparedOrder) -> Self {
        let (quantity, quote_quantity) = match order.amount {
            Amount::Base(quantity) => (Some(quantity), None),
            Amount::Quote(value) => (None, Some(value)),
        };
        Self {
            symbol: order.instrument.symbol.clone(),
            side: order.side,
            order_type: order.order_type,
            quantity,
            quote_quantity,
            price: order.price,
            trigger_price: order.trigger_price,
            trigger_by: order.trigger_by,
            time_in_force: order.time_in_force,
            reduce_only: order.reduce_only,
            position_side: order.position_side,
            take_profit: order.take_profit.map(Into::into),
            stop_loss: order.stop_loss.map(Into::into),
            client_order_id: order.client_order_id,
            leverage: order.leverage,
        }
    }
}

/// The answer to a placed order.
#[derive(Debug, Clone, Serialize)]
#[cfg_attr(feature = "contract", derive(schemars::JsonSchema))]
pub struct OrderAck {
    /// Id of the exchange.
    pub order_id: String,
    /// Your id, as it was sent. Null when the exchange takes none.
    pub client_order_id: Option<String>,
    /// Unified symbol.
    pub symbol: String,
    /// Side.
    pub side: OrderSide,
    /// Status in the answer. `pending` when the answer has none: the order is
    /// taken, whether it filled is not known yet.
    pub status: OrderStatus,
    /// Size that was sent, in coins.
    pub quantity: Option<Decimal>,
    /// Size filled so far, when the answer says it.
    pub filled: Option<Decimal>,
    /// Average price of the fills, when the answer says it.
    pub avg_price: Option<Decimal>,
    /// What became of the take profit.
    pub take_profit: ExitLeg,
    /// What became of the stop loss.
    pub stop_loss: ExitLeg,
    /// Time of the exchange.
    pub ts_us: Option<i64>,
}

impl From<core::OrderAck> for OrderAck {
    fn from(ack: core::OrderAck) -> Self {
        Self {
            order_id: ack.order_id,
            client_order_id: ack.client_order_id,
            symbol: ack.symbol,
            side: ack.side,
            status: ack.status,
            quantity: ack.quantity,
            filled: ack.filled,
            avg_price: ack.avg_price,
            take_profit: ack.take_profit.into(),
            stop_loss: ack.stop_loss.into(),
            ts_us: ack.ts_us,
        }
    }
}

/// What became of a take profit or a stop loss.
#[derive(Debug, Clone, Serialize)]
#[cfg_attr(feature = "contract", derive(schemars::JsonSchema))]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ExitLeg {
    /// Not asked for.
    NotRequested,
    /// Part of the order itself.
    Attached,
    /// A separate order.
    Placed {
        /// Its id.
        order_id: String,
    },
    /// Not placed. The position is open without it.
    Failed {
        /// Why.
        error: ErrorInfo,
    },
}

impl From<core::ExitLeg> for ExitLeg {
    fn from(leg: core::ExitLeg) -> Self {
        match leg {
            core::ExitLeg::NotRequested => Self::NotRequested,
            core::ExitLeg::Attached => Self::Attached,
            core::ExitLeg::Placed { order_id } => Self::Placed { order_id },
            core::ExitLeg::Failed { error } => Self::Failed {
                error: (&error).into(),
            },
        }
    }
}

/// One order sent to close a position. It has either `order` or `error`.
#[derive(Debug, Clone, Serialize)]
#[cfg_attr(feature = "contract", derive(schemars::JsonSchema))]
pub struct ClosedPosition {
    /// Side of the position.
    pub side: PositionSide,
    /// Size the order closes.
    pub quantity: Decimal,
    /// The placed order.
    pub order: Option<OrderAck>,
    /// Why the order was not placed. The position may still be open.
    pub error: Option<ErrorInfo>,
}

impl From<core::ClosedPosition> for ClosedPosition {
    fn from(closed: core::ClosedPosition) -> Self {
        let (order, error) = match closed.result {
            Ok(ack) => (Some(ack.into()), None),
            Err(error) => (None, Some((&error).into())),
        };
        Self {
            side: closed.side,
            quantity: closed.quantity,
            order,
            error,
        }
    }
}

/// An event of an account.
#[derive(Debug, Clone, Serialize)]
#[cfg_attr(feature = "contract", derive(schemars::JsonSchema))]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AccountEvent {
    /// An order changed.
    Order {
        /// The order.
        order: Order,
    },
    /// An order was executed, in part or in full.
    Fill {
        /// The execution.
        fill: Fill,
    },
    /// The connection was lost and is back. Events in between are gone: read
    /// open orders and positions again.
    Reconnected,
    /// A message could not be read. The connection stays open.
    Unreadable {
        /// Why.
        error: ErrorInfo,
    },
    /// The stream ended and will not come back. This is its last event.
    Closed {
        /// Why.
        error: ErrorInfo,
    },
}

/// An event of a market.
#[derive(Debug, Clone, Serialize)]
#[cfg_attr(feature = "contract", derive(schemars::JsonSchema))]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum MarketEvent {
    /// A trade.
    Trade {
        /// Unified symbol.
        symbol: String,
        /// Id of the exchange, unique for the symbol.
        trade_id: String,
        /// Price.
        price: Decimal,
        /// Size in base coins.
        quantity: Decimal,
        /// Side of the taker.
        taker_side: TakerSide,
        /// Time of the exchange.
        ts_us: i64,
        /// Time the message arrived.
        received_us: i64,
    },
    /// The order book, whole or changed. A level with the size 0 is gone.
    Book {
        /// Unified symbol.
        symbol: String,
        /// `snapshot` replaces the book, `delta` changes it.
        kind: BookUpdateKind,
        /// Bids. The size is the new one, not a difference.
        bids: Vec<BookLevel>,
        /// Asks. The size is the new one, not a difference.
        asks: Vec<BookLevel>,
        /// Number of the first change in this message.
        #[serde(serialize_with = "sequence")]
        #[cfg_attr(
            feature = "contract",
            schemars(schema_with = "crate::contract::sequence")
        )]
        first_sequence: Option<u64>,
        /// Number of the last change in this message.
        #[serde(serialize_with = "sequence")]
        #[cfg_attr(
            feature = "contract",
            schemars(schema_with = "crate::contract::sequence")
        )]
        last_sequence: Option<u64>,
        /// Number of the message before this one.
        #[serde(serialize_with = "sequence")]
        #[cfg_attr(
            feature = "contract",
            schemars(schema_with = "crate::contract::sequence")
        )]
        previous_sequence: Option<u64>,
        /// Time of the exchange.
        ts_us: i64,
        /// Time the message arrived.
        received_us: i64,
    },
    /// Part of the book is lost. Drop your copy: the next book event of the
    /// symbol is a snapshot.
    Gap {
        /// Unified symbol.
        symbol: String,
    },
    /// The connection was lost and is back. Trades in between may be missing.
    Reconnected {
        /// Time of the new connection.
        received_us: i64,
    },
}
