//! What a package sends: the settings of an exchange and the parameters of the
//! calls. The field documentation goes into every package.

use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer};
use tradersdk_core::exchange::{
    self as core, Amount, Interval, MarginMode, MarketType, OrderId, OrderSide, OrderType,
    PositionMode, PositionSide, TimeInForce, TriggerBy,
};
use tradersdk_core::secret::Credentials as CoreCredentials;
use tradersdk_core::ExchangeResult;

use crate::{invalid_request, number};

/// Settings of one market of one exchange.
#[derive(Deserialize)]
#[cfg_attr(feature = "contract", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ExchangeConfig {
    /// Name of the exchange, for example `bybit`.
    pub name: String,
    /// Spot or perpetual swaps.
    pub market_type: MarketType,
    /// API key of an account. Public calls work without one.
    #[serde(default, deserialize_with = "credentials")]
    pub credentials: Option<Credentials>,
    /// Use the test environment. An exchange without one is an error.
    #[serde(default)]
    pub testnet: bool,
    /// Scheme and host to use instead of the REST host of the exchange.
    #[serde(default)]
    pub http_host: Option<String>,
    /// Scheme and host to use instead of the WebSocket host of the exchange.
    #[serde(default)]
    pub ws_host: Option<String>,
    /// Broker for whom the exchange counts the orders. Only KuCoin reads it.
    #[serde(default, deserialize_with = "partner")]
    pub partner: Option<Partner>,
}

/// API key of an account.
#[derive(Deserialize)]
#[cfg_attr(feature = "contract", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Credentials {
    /// API key.
    #[cfg_attr(
        feature = "contract",
        schemars(schema_with = "crate::contract::secret")
    )]
    pub key: String,
    /// Secret of the key.
    #[cfg_attr(
        feature = "contract",
        schemars(schema_with = "crate::contract::secret")
    )]
    pub secret: String,
    /// Passphrase, on exchanges that have one.
    #[serde(default)]
    #[cfg_attr(
        feature = "contract",
        schemars(schema_with = "crate::contract::maybe_secret")
    )]
    pub passphrase: Option<String>,
}

/// A broker, as the exchange has registered it.
#[derive(Deserialize)]
#[cfg_attr(feature = "contract", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Partner {
    /// Id of the partner.
    pub id: String,
    /// Name of the broker.
    pub name: String,
    /// Key of the broker, which signs the id. It is not the key of an account.
    #[cfg_attr(
        feature = "contract",
        schemars(schema_with = "crate::contract::secret")
    )]
    pub key: String,
}

/// Read a value that holds a secret. The error of the JSON reader quotes what
/// it could not read, so it is not passed on.
fn secret<'de, T, D>(from: D, message: &str) -> Result<Option<T>, D::Error>
where
    T: serde::de::DeserializeOwned,
    D: Deserializer<'de>,
{
    let value = serde_json::Value::deserialize(from)
        .map_err(|_| <D::Error as serde::de::Error>::custom(message))?;
    serde_json::from_value(value).map_err(|_| serde::de::Error::custom(message))
}

fn credentials<'de, D: Deserializer<'de>>(from: D) -> Result<Option<Credentials>, D::Error> {
    secret(
        from,
        "credentials take a key, a secret and an optional passphrase, all as text",
    )
}

fn partner<'de, D: Deserializer<'de>>(from: D) -> Result<Option<Partner>, D::Error> {
    secret(from, "a partner takes an id, a name and a key, all as text")
}

impl ExchangeConfig {
    /// The settings as the library takes them.
    pub fn into_core(self) -> core::ExchangeConfig {
        let mut config = core::ExchangeConfig::new(self.market_type).testnet(self.testnet);
        if let Some(Credentials {
            key,
            secret,
            passphrase,
        }) = self.credentials
        {
            let credentials = CoreCredentials::new(key, secret);
            config = config.credentials(match passphrase {
                Some(passphrase) => credentials.with_passphrase(passphrase),
                None => credentials,
            });
        }
        if let Some(host) = self.http_host {
            config = config.http_host(host);
        }
        if let Some(host) = self.ws_host {
            config = config.ws_host(host);
        }
        if let Some(Partner { id, name, key }) = self.partner {
            config = config.partner(core::Partner::new(id, name, key));
        }
        config
    }
}

/// An order to place. Give its size as `quantity` or as `quote_quantity`.
#[derive(Deserialize)]
#[cfg_attr(feature = "contract", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct OrderRequest {
    /// Symbol: `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
    pub symbol: String,
    /// Buy or sell.
    pub side: OrderSide,
    /// Type.
    pub order_type: OrderType,
    /// Size in base coins, never in contracts. On inverse perpetuals it is in
    /// the quote currency. It is rounded down to the step of the instrument.
    #[serde(default, deserialize_with = "number::optional")]
    pub quantity: Option<Decimal>,
    /// Size as a value in the quote currency.
    #[serde(default, deserialize_with = "number::optional")]
    pub quote_quantity: Option<Decimal>,
    /// Limit price. A buy price is rounded down and a sell price up.
    #[serde(default, deserialize_with = "number::optional")]
    pub price: Option<Decimal>,
    /// Trigger price of a stop or a take profit order.
    #[serde(default, deserialize_with = "number::optional")]
    pub trigger_price: Option<Decimal>,
    /// Which price sets off the trigger. Without it the exchange chooses: the
    /// first of `trigger_by` in its order rules.
    #[serde(default)]
    pub trigger_by: Option<TriggerBy>,
    /// How long the order lives. Without it, until cancelled.
    #[serde(default)]
    pub time_in_force: Option<TimeInForce>,
    /// Only reduce a position, never open one.
    #[serde(default)]
    pub reduce_only: bool,
    /// The position to act on when the account holds a long and a short.
    #[serde(default)]
    pub position_side: Option<PositionSide>,
    /// Take profit of the new position.
    #[serde(default)]
    pub take_profit: Option<ExitTrigger>,
    /// Stop loss of the new position.
    #[serde(default)]
    pub stop_loss: Option<ExitTrigger>,
    /// Your id of the order. Without one the library makes it, where the
    /// exchange takes one.
    #[serde(default)]
    pub client_order_id: Option<String>,
    /// Leverage of this order, where the exchange takes one with it.
    #[serde(default)]
    pub leverage: Option<u32>,
}

/// A take profit or a stop loss.
#[derive(Deserialize)]
#[cfg_attr(feature = "contract", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ExitTrigger {
    /// Price that sets it off.
    #[serde(deserialize_with = "number::required")]
    pub trigger_price: Decimal,
    /// Limit price of the exit. Without one it leaves at the market price.
    #[serde(default, deserialize_with = "number::optional")]
    pub order_price: Option<Decimal>,
    /// Which price is watched. Without it the exchange chooses.
    #[serde(default)]
    pub trigger_by: Option<TriggerBy>,
}

impl From<ExitTrigger> for core::ExitTrigger {
    fn from(exit: ExitTrigger) -> Self {
        Self {
            trigger_price: exit.trigger_price,
            order_price: exit.order_price,
            trigger_by: exit.trigger_by,
        }
    }
}

impl OrderRequest {
    /// The order as the library takes it.
    pub fn into_core(self, exchange: &'static str) -> ExchangeResult<core::OrderRequest> {
        let amount = match (self.quantity, self.quote_quantity) {
            (Some(quantity), None) => Amount::Base(quantity),
            (None, Some(value)) => Amount::Quote(value),
            _ => {
                return Err(invalid_request(
                    exchange,
                    "order: give either quantity or quote_quantity",
                ))
            }
        };
        Ok(core::OrderRequest {
            symbol: self.symbol,
            side: self.side,
            order_type: self.order_type,
            amount,
            price: self.price,
            trigger_price: self.trigger_price,
            trigger_by: self.trigger_by,
            time_in_force: self.time_in_force,
            reduce_only: self.reduce_only,
            position_side: self.position_side,
            take_profit: self.take_profit.map(Into::into),
            stop_loss: self.stop_loss.map(Into::into),
            client_order_id: self.client_order_id,
            leverage: self.leverage,
        })
    }
}

/// A position to open from an amount of margin.
#[derive(Deserialize)]
#[cfg_attr(feature = "contract", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct EntryRequest {
    /// Symbol: `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
    pub symbol: String,
    /// Long or short.
    pub side: PositionSide,
    /// Margin in the settlement currency. The position is worth margin times
    /// leverage.
    #[serde(deserialize_with = "number::required")]
    pub margin: Decimal,
    /// Leverage. 1 on spot.
    pub leverage: u32,
    /// Take profit, in percent of price movement from the entry.
    #[serde(default, deserialize_with = "number::optional")]
    pub take_profit_percent: Option<Decimal>,
    /// Stop loss, in percent of price movement from the entry.
    #[serde(default, deserialize_with = "number::optional")]
    pub stop_loss_percent: Option<Decimal>,
    /// Price to work with. Without one the ticker is read first.
    #[serde(default, deserialize_with = "number::optional")]
    pub reference_price: Option<Decimal>,
    /// Your id of the order.
    #[serde(default)]
    pub client_order_id: Option<String>,
}

impl From<EntryRequest> for core::EntryRequest {
    fn from(entry: EntryRequest) -> Self {
        Self {
            symbol: entry.symbol,
            side: entry.side,
            margin: entry.margin,
            leverage: entry.leverage,
            take_profit_percent: entry.take_profit_percent,
            stop_loss_percent: entry.stop_loss_percent,
            reference_price: entry.reference_price,
            client_order_id: entry.client_order_id,
        }
    }
}

/// The id a call names, of the two an order has.
pub(crate) fn order_id(
    exchange: &'static str,
    order_id: Option<String>,
    client_order_id: Option<String>,
) -> ExchangeResult<OrderId> {
    match (order_id, client_order_id) {
        (Some(id), None) => Ok(OrderId::Exchange(id)),
        (None, Some(id)) => Ok(OrderId::Client(id)),
        _ => Err(invalid_request(
            exchange,
            "give either order_id or client_order_id",
        )),
    }
}

/// How many entries a call returns when the caller does not say.
const LIMIT: u32 = 100;
/// How many levels of a book.
const DEPTH: u32 = 50;
/// How many events wait for a slow reader.
const BUFFER: u32 = 1024;

fn limit() -> u32 {
    LIMIT
}

fn depth() -> u32 {
    DEPTH
}

fn buffer() -> u32 {
    BUFFER
}

fn yes() -> bool {
    true
}

/// The parameters of a call: a structure that refuses unknown names.
macro_rules! params {
    ($($name:ident { $($body:tt)* })*) => {
        $(
            /// Parameters of a call.
            #[derive(Deserialize)]
            #[cfg_attr(feature = "contract", derive(schemars::JsonSchema))]
            #[serde(deny_unknown_fields)]
            pub struct $name { $($body)* }
        )*
    };
}

params! {
    NoParams {}

    SymbolParams {
        /// Unified symbol, or the symbol of the exchange.
        pub symbol: String,
    }

    MaybeSymbolParams {
        /// Only this symbol.
        #[serde(default)]
        pub symbol: Option<String>,
    }

    OrderBookParams {
        /// Symbol: `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
        pub symbol: String,
        /// Levels on each side.
        #[serde(default = "depth")]
        pub depth: u32,
    }

    CandlesParams {
        /// Symbol: `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
        pub symbol: String,
        /// Length of a candle.
        pub interval: Interval,
        /// Start of the first candle. Without it the last ones are returned.
        #[serde(default)]
        pub since_us: Option<i64>,
        /// Most candles to return.
        #[serde(default = "limit")]
        pub limit: u32,
    }

    TradesParams {
        /// Symbol: `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
        pub symbol: String,
        /// Most trades to return.
        #[serde(default = "limit")]
        pub limit: u32,
    }

    SymbolHistoryParams {
        /// Symbol: `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
        pub symbol: String,
        /// The first entries from this time on. Without it the newest ones.
        #[serde(default)]
        pub since_us: Option<i64>,
        /// Most entries to return.
        #[serde(default = "limit")]
        pub limit: u32,
    }

    IntervalHistoryParams {
        /// Symbol: `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
        pub symbol: String,
        /// Time between two entries.
        pub interval: Interval,
        /// The first entries from this time on. Without it the newest ones.
        #[serde(default)]
        pub since_us: Option<i64>,
        /// Most entries to return.
        #[serde(default = "limit")]
        pub limit: u32,
    }

    AccountHistoryParams {
        /// Only this symbol. Some exchanges need one.
        #[serde(default)]
        pub symbol: Option<String>,
        /// The first entries from this time on. Without it the newest ones.
        #[serde(default)]
        pub since_us: Option<i64>,
        /// Most entries to return.
        #[serde(default = "limit")]
        pub limit: u32,
    }

    LeverageParams {
        /// Symbol: `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
        pub symbol: String,
        /// Leverage.
        pub leverage: u32,
    }

    MarginModeParams {
        /// Symbol: `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
        pub symbol: String,
        /// Cross or isolated.
        pub margin_mode: MarginMode,
    }

    PositionModeParams {
        /// Symbol: `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
        pub symbol: String,
        /// One position per symbol, or a long and a short.
        pub position_mode: PositionMode,
    }

    OrderParams {
        /// The order.
        pub order: OrderRequest,
    }

    EntryParams {
        /// The position to open.
        pub entry: EntryRequest,
    }

    OrderIdParams {
        /// Symbol: `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
        pub symbol: String,
        /// Id of the exchange. Give this or `client_order_id`.
        #[serde(default)]
        pub order_id: Option<String>,
        /// Your id of the order.
        #[serde(default)]
        pub client_order_id: Option<String>,
    }

    EditOrderParams {
        /// Symbol: `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
        pub symbol: String,
        /// Id of the exchange. Give this or `client_order_id`.
        #[serde(default)]
        pub order_id: Option<String>,
        /// Your id of the order.
        #[serde(default)]
        pub client_order_id: Option<String>,
        /// New total size, with the part already filled.
        #[serde(default, deserialize_with = "number::optional")]
        pub quantity: Option<Decimal>,
        /// New limit price.
        #[serde(default, deserialize_with = "number::optional")]
        pub price: Option<Decimal>,
    }

    ClosePositionParams {
        /// Symbol: `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
        pub symbol: String,
        /// Only this side of a hedged account.
        #[serde(default)]
        pub side: Option<PositionSide>,
    }

    AccountEventsParams {
        /// Events that wait for a slow reader.
        #[serde(default = "buffer")]
        pub buffer: u32,
    }

    MarketEventsParams {
        /// Unified symbols, or the symbols of the exchange.
        pub symbols: Vec<String>,
        /// Send trades.
        #[serde(default = "yes")]
        pub trades: bool,
        /// Send the order book: a snapshot, then changes.
        #[serde(default = "yes")]
        pub book: bool,
        /// Levels of the book. The nearest depth the exchange has is taken.
        #[serde(default)]
        pub book_depth: Option<u32>,
        /// Events that wait for a slow reader.
        #[serde(default = "buffer")]
        pub buffer: u32,
    }
}
