# Written by tradersdk-bindgen. Do not edit: run `cargo run -p tradersdk-bindgen`.
"""The types of the library."""

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from typing import Literal, Optional, Union

Number = Union[Decimal, int, str]
"""An exact number. A float is refused: 0.1 + 0.2 is not 0.3 there."""

ExchangeName = Literal[
    "binance",
    "bingx",
    "bitfinex",
    "bitflyer",
    "bitget",
    "bithumb",
    "bybit",
    "cryptocom",
    "deribit",
    "gate",
    "gemini",
    "htx",
    "hyperliquid",
    "kraken",
    "kucoin",
    "lbank",
    "mexc",
    "okx",
    "ourbit",
    "phemex",
    "upbit",
    "weex",
    "whitebit",
    "xt",
]
"""Names of the exchanges."""


MarketType = Literal[
    "spot",
    "swap",
]
"""Market type for trading."""


@dataclass(frozen=True)
class Credentials:
    """API key of an account."""

    key: str = field(repr=False)
    """API key."""

    secret: str = field(repr=False)
    """Secret of the key."""

    passphrase: Optional[str] = field(default=None, repr=False)
    """Passphrase, on exchanges that have one."""


@dataclass(frozen=True)
class Partner:
    """A broker, as the exchange has registered it."""

    id: str
    """Id of the partner."""

    name: str
    """Name of the broker."""

    key: str = field(repr=False)
    """Key of the broker, which signs the id. It is not the key of an account."""


@dataclass(frozen=True)
class ExchangeInfo:
    """What an exchange can do."""

    name: str
    """Name of the exchange."""

    market_type: MarketType
    """Spot or perpetual swaps."""

    capabilities: list[Capability]
    """The supported calls. The others are refused and send nothing."""

    order_rules: OrderRules
    """What an order can carry."""


Capability = Literal[
    "server_time",
    "ticker",
    "order_book",
    "candles",
    "public_trades",
    "funding_rate",
    "funding_history",
    "open_interest",
    "open_interest_history",
    "balances",
    "positions",
    "set_leverage",
    "set_margin_mode",
    "position_mode",
    "connect_orders",
    "place_order",
    "edit_order",
    "cancel_order",
    "cancel_all_orders",
    "get_order",
    "open_orders",
    "order_history",
    "fills",
    "account_events",
]
"""A call an adapter may support."""


@dataclass(frozen=True)
class OrderRules:
    """What an order of an exchange can carry."""

    order_types: list[OrderType]
    """Order types."""

    time_in_force: list[TimeInForce]
    """Lifetimes of a limit order."""

    trigger_by: list[TriggerBy]
    """Prices that can set off a trigger. The first is taken when an order names none."""

    spot_market_buy: MarketUnit
    """Unit of a spot market buy."""

    spot_market_sell: MarketUnit
    """Unit of a spot market sell."""

    reduce_only: bool
    """Whether an order can be limited to reducing a position."""

    position_side: bool
    """Whether an order can name the long or the short of a hedged account."""

    attached_exits: bool
    """Whether an order can carry its take profit and stop loss."""

    client_id: Optional[ClientIdRule]
    """Your ids of orders. Null when the exchange takes none: an order that names one is
    then refused.
    """

    leverage: list[InstrumentKind]
    """Contracts whose orders carry their leverage. Elsewhere an order that names one is
    refused.
    """


OrderType = Literal[
    "market",
    "limit",
    "stop_market",
    "stop_limit",
    "take_profit_market",
    "take_profit_limit",
    "trailing_stop",
]
"""Order type."""


TimeInForce = Literal[
    # Good Till Cancelled.
    "gtc",
    # Immediate Or Cancel.
    "ioc",
    # Fill Or Kill.
    "fok",
    # Post Only (maker only).
    "post_only",
    # Good Till Crossing (post-only on some exchanges).
    "gtx",
]
"""Time in force for orders."""


TriggerBy = Literal[
    # Last trade.
    "last",
    # Mark price.
    "mark",
    # Index price.
    "index",
]
"""Which price sets off a trigger."""


MarketUnit = Literal[
    # Base coins only.
    "base",
    # Quote currency only.
    "quote",
    # Both.
    "either",
]
"""Unit in which an exchange takes the size of a spot market order. The library converts
at the best price.
"""


@dataclass(frozen=True)
class ClientIdRule:
    """What your id of an order may look like."""

    format: ClientIdFormat
    """Shape of the id."""

    max_len: int
    """Longest id, with the prefix."""

    prefix: str
    """Text every id starts with. It is added when it is missing."""


ClientIdFormat = Literal[
    # Letters and digits.
    "alphanumeric",
    # Letters, digits, `-` and `_`.
    "dashed",
    # Digits, a positive number that fits 63 bits.
    "digits",
    # A UUID with dashes.
    "uuid",
    # `0x` and 32 hexadecimal digits.
    "hex128",
]
"""Shape of your id of an order."""


InstrumentKind = Literal[
    # Coins change hands.
    "spot",
    # A perpetual settled in the quote currency. Sizes are in base coins.
    "linear",
    # A perpetual settled in the base coin. Sizes are in the quote currency.
    "inverse",
]
"""How the size and the profit of an instrument are counted."""


@dataclass(frozen=True)
class ErrorInfo:
    """An error of a call."""

    kind: ErrorKind
    """What went wrong."""

    exchange: str
    """Name of the exchange, or `tradersdk` when no exchange is part of it."""

    code: Optional[str]
    """Code of the exchange."""

    message: str
    """Text of the exchange or of the library."""

    client_order_id: Optional[str]
    """Your id of the order that the error is about. After `outcome_unknown` look the
    order up by it before you send another one.
    """

    retry_after_us: Optional[int]
    """How long to wait before the next request."""

    retryable: bool
    """Whether the same call can work when it is repeated. Never true when an order may
    have been placed.
    """


ErrorKind = Literal[
    # No connection could be made. The request never reached the exchange.
    "network",
    # A read got no answer in time.
    "timeout",
    # The exchange answered that it cannot serve the request now.
    "unavailable",
    # The key, the signature or the timestamp was refused, or there is no key.
    "authentication",
    # The key is valid and lacks the permission, or the IP is not allowed.
    "permission_denied",
    # Too many requests. The error says how long to wait, when it is known.
    "rate_limited",
    # Not enough balance or margin.
    "insufficient_funds",
    # The exchange does not list the symbol, or the symbol is ambiguous.
    "symbol_not_found",
    # No order with this id.
    "order_not_found",
    # The order breaks the rules of the instrument. Nothing was sent.
    "invalid_order",
    # The exchange received the order and refused it.
    "order_rejected",
    # No open position to act on.
    "position_not_found",
    # The answer could not be read.
    "invalid_response",
    # The call itself is wrong: a parameter is missing, misspelled or out of range.
    # Nothing was sent.
    "invalid_request",
    # The adapter or the exchange cannot do this. Nothing was sent.
    "unsupported",
    # A request that changes state was sent and its result is unknown.
    #
    # The order may exist. Look it up by the `client_order_id` of the error before
    # sending another one.
    "outcome_unknown",
    # The WebSocket connection failed or closed.
    "web_socket",
    # Another error reported by the exchange.
    "exchange",
    # Anything else.
    "other",
]
"""What went wrong, in terms a caller can act on."""


@dataclass(frozen=True)
class Instrument:
    """An instrument and the rules of its orders."""

    symbol: str
    """Unified symbol: `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual."""

    native: str
    """Symbol of the exchange."""

    native_id: Optional[str]
    """Numeric or internal id, on exchanges that use one in requests."""

    base: str
    """Base coin."""

    quote: str
    """Quote currency."""

    settle: Optional[str]
    """Settlement currency of a perpetual."""

    market_type: MarketType
    """Spot or swap."""

    kind: InstrumentKind
    """How sizes are counted."""

    contract_size: Decimal
    """Size of one contract, in the unit of sizes. 1 on spot."""

    price_rule: PriceRule
    """Accepted prices."""

    qty_step: Decimal
    """Sizes are multiples of this."""

    min_qty: Optional[Decimal]
    """Smallest size of an order."""

    max_qty: Optional[Decimal]
    """Largest size of a limit order."""

    max_market_qty: Optional[Decimal]
    """Largest size of a market order, when it differs from `max_qty`."""

    quote_step: Decimal
    """Step of an amount given in the quote currency (spot market orders)."""

    min_notional: Optional[Decimal]
    """Smallest value of an order in the quote currency."""

    max_leverage: Optional[int]
    """Highest leverage."""

    active: bool
    """Whether the instrument trades normally. When it does not, only orders that reduce
    a position are sent.
    """


@dataclass(frozen=True)
class PriceTickRule:
    """Multiples of one tick."""

    type: Literal["tick"] = field(default="tick", init=False)

    tick: Decimal
    """The tick."""


@dataclass(frozen=True)
class PriceSignificantDigitsRule:
    """A number of significant digits. Whole numbers are always accepted."""

    type: Literal["significant_digits"] = field(default="significant_digits", init=False)

    digits: int
    """Significant digits."""

    max_decimals: int
    """Most digits after the point."""


@dataclass(frozen=True)
class PriceBandsRule:
    """The tick depends on the price."""

    type: Literal["bands"] = field(default="bands", init=False)

    bands: list[PriceBand]
    """Bands, from the lowest price up."""


PriceRule = Union[
    PriceTickRule,
    PriceSignificantDigitsRule,
    PriceBandsRule,
]
"""Which prices an instrument accepts."""


@dataclass(frozen=True)
class PriceBand:
    """The tick of prices from `from` up to the next band."""

    from_: Decimal
    """Lowest price of the band."""

    tick: Decimal
    """Tick inside the band."""


@dataclass(frozen=True)
class Ticker:
    """Prices and 24-hour statistics of an instrument."""

    symbol: str
    """Unified symbol."""

    last: Optional[Decimal]
    """Price of the last trade."""

    bid: Optional[Decimal]
    """Best bid."""

    ask: Optional[Decimal]
    """Best ask."""

    mark: Optional[Decimal]
    """Mark price."""

    index: Optional[Decimal]
    """Index price."""

    high_24h: Optional[Decimal]
    """Highest price in 24 hours."""

    low_24h: Optional[Decimal]
    """Lowest price in 24 hours."""

    open_24h: Optional[Decimal]
    """Price 24 hours ago. Some exchanges send only the change since then. The price is
    worked out from it there, and is as exact as that change.
    """

    volume_24h: Optional[Decimal]
    """Traded size in 24 hours, in base coins. A trade counts once, not once for the
    buyer and once for the seller.
    """

    turnover_24h: Optional[Decimal]
    """Traded value in 24 hours, in the quote currency."""

    ts_us: Optional[int]
    """Time of the values."""


@dataclass(frozen=True)
class OrderBook:
    """Order book."""

    symbol: str
    """Unified symbol."""

    bids: list[BookLevel]
    """Bids, highest first."""

    asks: list[BookLevel]
    """Asks, lowest first."""

    sequence: Optional[int]
    """Update number of the exchange."""

    ts_us: Optional[int]
    """Time of the snapshot."""


@dataclass(frozen=True)
class BookLevel:
    """One price level of a book."""

    price: Decimal
    """Price."""

    quantity: Decimal
    """Size at the price."""


Interval = Literal[
    "1m",
    "3m",
    "5m",
    "15m",
    "30m",
    "1h",
    "2h",
    "4h",
    "6h",
    "12h",
    "1d",
    "1w",
]
"""Candlestick interval.

An exchange without candles of a length answers with the error `unsupported`.
"""


@dataclass(frozen=True)
class Candle:
    """One candle."""

    open_us: int
    """Start of the candle."""

    open: Decimal
    """First price."""

    high: Decimal
    """Highest price."""

    low: Decimal
    """Lowest price."""

    close: Decimal
    """Last price."""

    volume: Decimal
    """Traded size in base coins. A trade counts once."""

    turnover: Optional[Decimal]
    """Traded value in the quote currency."""


@dataclass(frozen=True)
class PublicTrade:
    """A trade of the public tape."""

    id: Optional[str]
    """Id of the exchange."""

    symbol: str
    """Unified symbol."""

    price: Decimal
    """Price."""

    quantity: Decimal
    """Size."""

    side: OrderSide
    """Side of the taker."""

    ts_us: int
    """Time of the trade."""


OrderSide = Literal[
    "buy",
    "sell",
]
"""Order side (buy/sell)."""


@dataclass(frozen=True)
class FundingRate:
    """A funding rate."""

    symbol: str
    """Unified symbol."""

    rate: Decimal
    """Rate of one interval: 0.0001 is 0.01%."""

    funding_us: int
    """When the rate is or was paid."""

    interval_us: Optional[int]
    """Time between two payments."""


@dataclass(frozen=True)
class OpenInterest:
    """Open interest of a perpetual."""

    symbol: str
    """Unified symbol."""

    quantity: Decimal
    """Open size. A long position and the short one against it count once."""

    value: Optional[Decimal]
    """Open value in the quote currency."""

    ts_us: Optional[int]
    """Time of the value."""


@dataclass(frozen=True)
class Balances:
    """Money of an account."""

    assets: list[AssetBalance]
    """Coins with a balance."""

    equity: Optional[Decimal]
    """Value of the account with open profit, when the exchange counts it."""

    available: Optional[Decimal]
    """Margin a new position can use, when the exchange counts it."""

    currency: Optional[str]
    """Currency of `equity` and `available`."""


@dataclass(frozen=True)
class AssetBalance:
    """One coin of an account."""

    asset: str
    """Coin."""

    total: Decimal
    """Everything the account owns of it."""

    available: Decimal
    """What a new order can use."""


@dataclass(frozen=True)
class Position:
    """An open position."""

    symbol: str
    """Unified symbol."""

    side: PositionSide
    """Long or short."""

    quantity: Decimal
    """Size, always positive."""

    entry_price: Optional[Decimal]
    """Average entry price."""

    mark_price: Optional[Decimal]
    """Mark price."""

    liquidation_price: Optional[Decimal]
    """Liquidation price."""

    leverage: Optional[Decimal]
    """Leverage."""

    margin_mode: Optional[MarginMode]
    """Cross or isolated."""

    margin: Optional[Decimal]
    """Margin of the position, in the settlement currency."""

    unrealized_pnl: Optional[Decimal]
    """Open profit, in the settlement currency."""

    hedged: bool
    """Whether the account can hold a long and a short at once."""

    updated_us: Optional[int]
    """Time of the last change."""


PositionSide = Literal[
    "long",
    "short",
]
"""Position side."""


MarginMode = Literal[
    "cross",
    "isolated",
]
"""Margin mode."""


PositionMode = Literal[
    # One position: a sell reduces a long.
    "one_way",
    # A long and a short side by side.
    "hedge",
]
"""Whether an account holds one position per instrument or two."""


@dataclass(frozen=True)
class OrderRequest:
    """An order to place. Give its size as `quantity` or as `quote_quantity`."""

    symbol: str
    """Symbol: `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual."""

    side: OrderSide
    """Buy or sell."""

    order_type: OrderType
    """Type."""

    quantity: Optional[Number] = None
    """Size in base coins, never in contracts. On inverse perpetuals it is in the quote
    currency. It is rounded down to the step of the instrument.
    """

    quote_quantity: Optional[Number] = None
    """Size as a value in the quote currency."""

    price: Optional[Number] = None
    """Limit price. A buy price is rounded down and a sell price up."""

    trigger_price: Optional[Number] = None
    """Trigger price of a stop or a take profit order."""

    trigger_by: Optional[TriggerBy] = None
    """Which price sets off the trigger. Without it the exchange chooses: the first of
    `trigger_by` in its order rules.
    """

    time_in_force: Optional[TimeInForce] = None
    """How long the order lives. Without it, until cancelled."""

    reduce_only: bool = False
    """Only reduce a position, never open one."""

    position_side: Optional[PositionSide] = None
    """The position to act on when the account holds a long and a short."""

    take_profit: Optional[ExitTrigger] = None
    """Take profit of the new position."""

    stop_loss: Optional[ExitTrigger] = None
    """Stop loss of the new position."""

    client_order_id: Optional[str] = None
    """Your id of the order. Without one the library makes it, where the exchange takes
    one.
    """

    leverage: Optional[int] = None
    """Leverage of this order, where the exchange takes one with it."""


@dataclass(frozen=True)
class ExitTrigger:
    """A take profit or a stop loss."""

    trigger_price: Number
    """Price that sets it off."""

    order_price: Optional[Number] = None
    """Limit price of the exit. Without one it leaves at the market price."""

    trigger_by: Optional[TriggerBy] = None
    """Which price is watched. Without it the exchange chooses."""


@dataclass(frozen=True)
class PreparedOrder:
    """An order after its checks and rounding. Nothing was sent."""

    symbol: str
    """Unified symbol."""

    side: OrderSide
    """Buy or sell."""

    order_type: OrderType
    """Type."""

    quantity: Optional[Decimal]
    """Rounded size in coins. Null when the order is sent as a value."""

    quote_quantity: Optional[Decimal]
    """Rounded value in the quote currency. Only for a spot market order."""

    price: Optional[Decimal]
    """Rounded limit price. Present for limit types only."""

    trigger_price: Optional[Decimal]
    """Rounded trigger price. Present for stop and take profit types only."""

    trigger_by: TriggerBy
    """Which price sets off the trigger."""

    time_in_force: TimeInForce
    """How long the order lives."""

    reduce_only: bool
    """Only reduce a position."""

    position_side: Optional[PositionSide]
    """The position of a hedged account."""

    take_profit: Optional[PreparedExit]
    """Take profit."""

    stop_loss: Optional[PreparedExit]
    """Stop loss."""

    client_order_id: Optional[str]
    """Your id of the order."""

    leverage: Optional[int]
    """Leverage of this order."""


@dataclass(frozen=True)
class PreparedExit:
    """A take profit or a stop loss after rounding."""

    trigger_price: Decimal
    """Price that sets it off."""

    order_price: Optional[Decimal]
    """Limit price of the exit. Null to leave at the market price."""

    trigger_by: TriggerBy
    """Which price is watched."""


@dataclass(frozen=True)
class OrderAck:
    """The answer to a placed order."""

    order_id: str
    """Id of the exchange."""

    client_order_id: Optional[str]
    """Your id, as it was sent. Null when the exchange takes none."""

    symbol: str
    """Unified symbol."""

    side: OrderSide
    """Side."""

    status: OrderStatus
    """Status in the answer. `pending` when the answer has none: the order is taken,
    whether it filled is not known yet.
    """

    quantity: Optional[Decimal]
    """Size that was sent, in coins."""

    filled: Optional[Decimal]
    """Size filled so far, when the answer says it."""

    avg_price: Optional[Decimal]
    """Average price of the fills, when the answer says it."""

    take_profit: ExitLeg
    """What became of the take profit."""

    stop_loss: ExitLeg
    """What became of the stop loss."""

    ts_us: Optional[int]
    """Time of the exchange."""


OrderStatus = Literal[
    # Order is pending (submitted but not yet accepted by exchange).
    "pending",
    # Order is created but not yet filled.
    "new",
    # Order is partially filled.
    "partially_filled",
    # Order is fully filled.
    "filled",
    # Order was cancelled.
    "cancelled",
    # Order was rejected.
    "rejected",
    # Order expired.
    "expired",
    # The exchange sent a status this version does not know. The order may still be
    # open: ask the exchange before acting on it.
    "unknown",
]
"""Order status."""


@dataclass(frozen=True)
class ExitNotRequestedLeg:
    """Not asked for."""

    type: Literal["not_requested"] = field(default="not_requested", init=False)


@dataclass(frozen=True)
class ExitAttachedLeg:
    """Part of the order itself."""

    type: Literal["attached"] = field(default="attached", init=False)


@dataclass(frozen=True)
class ExitPlacedLeg:
    """A separate order."""

    type: Literal["placed"] = field(default="placed", init=False)

    order_id: str
    """Its id."""


@dataclass(frozen=True)
class ExitFailedLeg:
    """Not placed. The position is open without it."""

    type: Literal["failed"] = field(default="failed", init=False)

    error: ErrorInfo
    """Why."""


ExitLeg = Union[
    ExitNotRequestedLeg,
    ExitAttachedLeg,
    ExitPlacedLeg,
    ExitFailedLeg,
]
"""What became of a take profit or a stop loss."""


@dataclass(frozen=True)
class EditAck:
    """The ids of an order after it was changed."""

    order_id: str
    """Id of the exchange. It is a new one where the exchange replaces the order."""

    client_order_id: Optional[str]
    """Id of the client, when the answer or the call named it."""

    ts_us: Optional[int]
    """Time of the exchange."""


@dataclass(frozen=True)
class Order:
    """State of an order."""

    order_id: str
    """Id of the exchange."""

    client_order_id: Optional[str]
    """Id given by the client."""

    symbol: str
    """Unified symbol."""

    side: OrderSide
    """Side."""

    order_type: Optional[OrderType]
    """Type, when the library has a name for it."""

    status: OrderStatus
    """Status. `unknown` when the library has no name for it."""

    raw_status: str
    """Status as the exchange sent it."""

    price: Optional[Decimal]
    """Limit price."""

    trigger_price: Optional[Decimal]
    """Trigger price."""

    quantity: Optional[Decimal]
    """Ordered size."""

    quote_quantity: Optional[Decimal]
    """Ordered amount, for an order given in the quote currency."""

    filled: Decimal
    """Filled size."""

    avg_price: Optional[Decimal]
    """Average price of the fills."""

    fee: Optional[Fee]
    """Fee so far."""

    time_in_force: Optional[TimeInForce]
    """How long the order lives."""

    reduce_only: bool
    """Whether it can only reduce a position."""

    created_us: Optional[int]
    """Creation time."""

    updated_us: Optional[int]
    """Time of the last change."""


@dataclass(frozen=True)
class Fee:
    """A fee."""

    amount: Decimal
    """Amount paid. Negative for a rebate."""

    asset: str
    """Coin it was paid in."""


@dataclass(frozen=True)
class Fill:
    """One execution of an order."""

    fill_id: str
    """Id of the execution."""

    order_id: str
    """Order it belongs to."""

    client_order_id: Optional[str]
    """Client id of the order."""

    symbol: str
    """Unified symbol."""

    side: OrderSide
    """Side of the order."""

    price: Decimal
    """Price."""

    quantity: Decimal
    """Size."""

    fee: Optional[Fee]
    """Fee."""

    is_maker: Optional[bool]
    """Whether the order was in the book."""

    ts_us: int
    """Time of the execution."""


@dataclass(frozen=True)
class ClosedPosition:
    """One order sent to close a position. It has either `order` or `error`."""

    side: PositionSide
    """Side of the position."""

    quantity: Decimal
    """Size the order closes."""

    order: Optional[OrderAck]
    """The placed order."""

    error: Optional[ErrorInfo]
    """Why the order was not placed. The position may still be open."""


@dataclass(frozen=True)
class EntryRequest:
    """A position to open from an amount of margin."""

    symbol: str
    """Symbol: `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual."""

    side: PositionSide
    """Long or short."""

    margin: Number
    """Margin in the settlement currency. The position is worth margin times leverage."""

    leverage: int
    """Leverage. 1 on spot."""

    take_profit_percent: Optional[Number] = None
    """Take profit, in percent of price movement from the entry."""

    stop_loss_percent: Optional[Number] = None
    """Stop loss, in percent of price movement from the entry."""

    reference_price: Optional[Number] = None
    """Price to work with. Without one the ticker is read first."""

    client_order_id: Optional[str] = None
    """Your id of the order."""


@dataclass(frozen=True)
class AccountOrderEvent:
    """An order changed."""

    type: Literal["order"] = field(default="order", init=False)

    order: Order
    """The order."""


@dataclass(frozen=True)
class AccountFillEvent:
    """An order was executed, in part or in full."""

    type: Literal["fill"] = field(default="fill", init=False)

    fill: Fill
    """The execution."""


@dataclass(frozen=True)
class AccountReconnectedEvent:
    """The connection was lost and is back. Events in between are gone: read open orders
    and positions again.
    """

    type: Literal["reconnected"] = field(default="reconnected", init=False)


@dataclass(frozen=True)
class AccountUnreadableEvent:
    """A message could not be read. The connection stays open."""

    type: Literal["unreadable"] = field(default="unreadable", init=False)

    error: ErrorInfo
    """Why."""


@dataclass(frozen=True)
class AccountClosedEvent:
    """The stream ended and will not come back. This is its last event."""

    type: Literal["closed"] = field(default="closed", init=False)

    error: ErrorInfo
    """Why."""


AccountEvent = Union[
    AccountOrderEvent,
    AccountFillEvent,
    AccountReconnectedEvent,
    AccountUnreadableEvent,
    AccountClosedEvent,
]
"""An event of an account."""


@dataclass(frozen=True)
class MarketTradeEvent:
    """A trade."""

    type: Literal["trade"] = field(default="trade", init=False)

    symbol: str
    """Unified symbol."""

    trade_id: str
    """Id of the exchange, unique for the symbol."""

    price: Decimal
    """Price."""

    quantity: Decimal
    """Size in base coins."""

    taker_side: TakerSide
    """Side of the taker."""

    ts_us: int
    """Time of the exchange."""

    received_us: int
    """Time the message arrived."""


@dataclass(frozen=True)
class MarketBookEvent:
    """The order book, whole or changed. A level with the size 0 is gone."""

    type: Literal["book"] = field(default="book", init=False)

    symbol: str
    """Unified symbol."""

    kind: BookUpdateKind
    """`snapshot` replaces the book, `delta` changes it."""

    bids: list[BookLevel]
    """Bids. The size is the new one, not a difference."""

    asks: list[BookLevel]
    """Asks. The size is the new one, not a difference."""

    first_sequence: Optional[int]
    """Number of the first change in this message."""

    last_sequence: Optional[int]
    """Number of the last change in this message."""

    previous_sequence: Optional[int]
    """Number of the message before this one."""

    ts_us: int
    """Time of the exchange."""

    received_us: int
    """Time the message arrived."""


@dataclass(frozen=True)
class MarketGapEvent:
    """Part of the book is lost. Drop your copy: the next book event of the symbol is a
    snapshot.
    """

    type: Literal["gap"] = field(default="gap", init=False)

    symbol: str
    """Unified symbol."""


@dataclass(frozen=True)
class MarketReconnectedEvent:
    """The connection was lost and is back. Trades in between may be missing."""

    type: Literal["reconnected"] = field(default="reconnected", init=False)

    received_us: int
    """Time of the new connection."""


MarketEvent = Union[
    MarketTradeEvent,
    MarketBookEvent,
    MarketGapEvent,
    MarketReconnectedEvent,
]
"""An event of a market."""


TakerSide = Literal[
    "buy",
    "sell",
    "unknown",
]
"""Aggressor (taker) side of a public trade."""


BookUpdateKind = Literal[
    # Full replacement of the local book (initial sync or venue resend).
    "snapshot",
    # Incremental change. A level with `quantity == 0.0` is removed.
    "delta",
]
"""Whether a book message replaces the book or patches it."""


__all__ = [
    "AccountClosedEvent",
    "AccountEvent",
    "AccountFillEvent",
    "AccountOrderEvent",
    "AccountReconnectedEvent",
    "AccountUnreadableEvent",
    "AssetBalance",
    "Balances",
    "BookLevel",
    "BookUpdateKind",
    "Candle",
    "Capability",
    "ClientIdFormat",
    "ClientIdRule",
    "ClosedPosition",
    "Credentials",
    "EditAck",
    "EntryRequest",
    "ErrorInfo",
    "ErrorKind",
    "ExchangeInfo",
    "ExchangeName",
    "ExitAttachedLeg",
    "ExitFailedLeg",
    "ExitLeg",
    "ExitNotRequestedLeg",
    "ExitPlacedLeg",
    "ExitTrigger",
    "Fee",
    "Fill",
    "FundingRate",
    "Instrument",
    "InstrumentKind",
    "Interval",
    "MarginMode",
    "MarketBookEvent",
    "MarketEvent",
    "MarketGapEvent",
    "MarketReconnectedEvent",
    "MarketTradeEvent",
    "MarketType",
    "MarketUnit",
    "Number",
    "OpenInterest",
    "Order",
    "OrderAck",
    "OrderBook",
    "OrderRequest",
    "OrderRules",
    "OrderSide",
    "OrderStatus",
    "OrderType",
    "Partner",
    "Position",
    "PositionMode",
    "PositionSide",
    "PreparedExit",
    "PreparedOrder",
    "PriceBand",
    "PriceBandsRule",
    "PriceRule",
    "PriceSignificantDigitsRule",
    "PriceTickRule",
    "PublicTrade",
    "TakerSide",
    "Ticker",
    "TimeInForce",
    "TriggerBy",
]
