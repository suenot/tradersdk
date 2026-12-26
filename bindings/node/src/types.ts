// Written by tradersdk-bindgen. Do not edit: run `cargo run -p tradersdk-bindgen`.

/** An exact number as text, such as `47110.5`. Give it to a library for decimals to calculate. */
export type Decimal = string;

/** Names of the exchanges. */
export type ExchangeName =
  | "binance"
  | "bingx"
  | "bitfinex"
  | "bitflyer"
  | "bitget"
  | "bithumb"
  | "bybit"
  | "cryptocom"
  | "deribit"
  | "gate"
  | "gemini"
  | "htx"
  | "hyperliquid"
  | "kraken"
  | "kucoin"
  | "lbank"
  | "mexc"
  | "okx"
  | "ourbit"
  | "phemex"
  | "upbit"
  | "weex"
  | "whitebit"
  | "xt";

/** Market type for trading. */
export type MarketType =
  | "spot"
  | "swap";

/** API key of an account. */
export interface Credentials {
  /** API key. */
  key: string;
  /** Secret of the key. */
  secret: string;
  /** Passphrase, on exchanges that have one. */
  passphrase?: string | null | undefined;
}

/** A broker, as the exchange has registered it. */
export interface Partner {
  /** Id of the partner. */
  id: string;
  /** Name of the broker. */
  name: string;
  /** Key of the broker, which signs the id. It is not the key of an account. */
  key: string;
}

/** What an exchange can do. */
export interface ExchangeInfo {
  /** Name of the exchange. */
  name: string;
  /** Spot or perpetual swaps. */
  market_type: MarketType;
  /** The supported calls. The others are refused and send nothing. */
  capabilities: Capability[];
  /** What an order can carry. */
  order_rules: OrderRules;
}

/** A call an adapter may support. */
export type Capability =
  | "server_time"
  | "ticker"
  | "order_book"
  | "candles"
  | "public_trades"
  | "funding_rate"
  | "funding_history"
  | "open_interest"
  | "open_interest_history"
  | "balances"
  | "positions"
  | "set_leverage"
  | "set_margin_mode"
  | "position_mode"
  | "connect_orders"
  | "place_order"
  | "edit_order"
  | "cancel_order"
  | "cancel_all_orders"
  | "get_order"
  | "open_orders"
  | "order_history"
  | "fills"
  | "account_events";

/** What an order of an exchange can carry. */
export interface OrderRules {
  /** Order types. */
  order_types: OrderType[];
  /** Lifetimes of a limit order. */
  time_in_force: TimeInForce[];
  /** Prices that can set off a trigger. The first is taken when an order names none. */
  trigger_by: TriggerBy[];
  /** Unit of a spot market buy. */
  spot_market_buy: MarketUnit;
  /** Unit of a spot market sell. */
  spot_market_sell: MarketUnit;
  /** Whether an order can be limited to reducing a position. */
  reduce_only: boolean;
  /** Whether an order can name the long or the short of a hedged account. */
  position_side: boolean;
  /** Whether an order can carry its take profit and stop loss. */
  attached_exits: boolean;
  /**
   * Your ids of orders. Null when the exchange takes none: an order that names one is
   * then refused.
   */
  client_id: ClientIdRule | null;
  /**
   * Contracts whose orders carry their leverage. Elsewhere an order that names one is
   * refused.
   */
  leverage: InstrumentKind[];
}

/** Order type. */
export type OrderType =
  | "market"
  | "limit"
  | "stop_market"
  | "stop_limit"
  | "take_profit_market"
  | "take_profit_limit"
  | "trailing_stop";

/** Time in force for orders. */
export type TimeInForce =
  /** Good Till Cancelled. */
  | "gtc"
  /** Immediate Or Cancel. */
  | "ioc"
  /** Fill Or Kill. */
  | "fok"
  /** Post Only (maker only). */
  | "post_only"
  /** Good Till Crossing (post-only on some exchanges). */
  | "gtx";

/** Which price sets off a trigger. */
export type TriggerBy =
  /** Last trade. */
  | "last"
  /** Mark price. */
  | "mark"
  /** Index price. */
  | "index";

/**
 * Unit in which an exchange takes the size of a spot market order. The library
 * converts at the best price.
 */
export type MarketUnit =
  /** Base coins only. */
  | "base"
  /** Quote currency only. */
  | "quote"
  /** Both. */
  | "either";

/** What your id of an order may look like. */
export interface ClientIdRule {
  /** Shape of the id. */
  format: ClientIdFormat;
  /** Longest id, with the prefix. */
  max_len: number;
  /** Text every id starts with. It is added when it is missing. */
  prefix: string;
}

/** Shape of your id of an order. */
export type ClientIdFormat =
  /** Letters and digits. */
  | "alphanumeric"
  /** Letters, digits, `-` and `_`. */
  | "dashed"
  /** Digits, a positive number that fits 63 bits. */
  | "digits"
  /** A UUID with dashes. */
  | "uuid"
  /** `0x` and 32 hexadecimal digits. */
  | "hex128";

/** How the size and the profit of an instrument are counted. */
export type InstrumentKind =
  /** Coins change hands. */
  | "spot"
  /** A perpetual settled in the quote currency. Sizes are in base coins. */
  | "linear"
  /** A perpetual settled in the base coin. Sizes are in the quote currency. */
  | "inverse";

/** An error of a call. */
export interface ErrorInfo {
  /** What went wrong. */
  kind: ErrorKind;
  /** Name of the exchange, or `tradersdk` when no exchange is part of it. */
  exchange: string;
  /** Code of the exchange. */
  code: string | null;
  /** Text of the exchange or of the library. */
  message: string;
  /**
   * Your id of the order that the error is about. After `outcome_unknown` look the
   * order up by it before you send another one.
   */
  client_order_id: string | null;
  /** How long to wait before the next request. */
  retry_after_us: number | null;
  /**
   * Whether the same call can work when it is repeated. Never true when an order may
   * have been placed.
   */
  retryable: boolean;
}

/** What went wrong, in terms a caller can act on. */
export type ErrorKind =
  /** No connection could be made. The request never reached the exchange. */
  | "network"
  /** A read got no answer in time. */
  | "timeout"
  /** The exchange answered that it cannot serve the request now. */
  | "unavailable"
  /** The key, the signature or the timestamp was refused, or there is no key. */
  | "authentication"
  /** The key is valid and lacks the permission, or the IP is not allowed. */
  | "permission_denied"
  /** Too many requests. The error says how long to wait, when it is known. */
  | "rate_limited"
  /** Not enough balance or margin. */
  | "insufficient_funds"
  /** The exchange does not list the symbol, or the symbol is ambiguous. */
  | "symbol_not_found"
  /** No order with this id. */
  | "order_not_found"
  /** The order breaks the rules of the instrument. Nothing was sent. */
  | "invalid_order"
  /** The exchange received the order and refused it. */
  | "order_rejected"
  /** No open position to act on. */
  | "position_not_found"
  /** The answer could not be read. */
  | "invalid_response"
  /**
   * The call itself is wrong: a parameter is missing, misspelled or out of range.
   * Nothing was sent.
   */
  | "invalid_request"
  /** The adapter or the exchange cannot do this. Nothing was sent. */
  | "unsupported"
  /**
   * A request that changes state was sent and its result is unknown.
   *
   * The order may exist. Look it up by the `client_order_id` of the error before
   * sending another one.
   */
  | "outcome_unknown"
  /** The WebSocket connection failed or closed. */
  | "web_socket"
  /** Another error reported by the exchange. */
  | "exchange"
  /** Anything else. */
  | "other";

/** An instrument and the rules of its orders. */
export interface Instrument {
  /** Unified symbol: `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual. */
  symbol: string;
  /** Symbol of the exchange. */
  native: string;
  /** Numeric or internal id, on exchanges that use one in requests. */
  native_id: string | null;
  /** Base coin. */
  base: string;
  /** Quote currency. */
  quote: string;
  /** Settlement currency of a perpetual. */
  settle: string | null;
  /** Spot or swap. */
  market_type: MarketType;
  /** How sizes are counted. */
  kind: InstrumentKind;
  /** Size of one contract, in the unit of sizes. 1 on spot. */
  contract_size: Decimal;
  /** Accepted prices. */
  price_rule: PriceRule;
  /** Sizes are multiples of this. */
  qty_step: Decimal;
  /** Smallest size of an order. */
  min_qty: Decimal | null;
  /** Largest size of a limit order. */
  max_qty: Decimal | null;
  /** Largest size of a market order, when it differs from `max_qty`. */
  max_market_qty: Decimal | null;
  /** Step of an amount given in the quote currency (spot market orders). */
  quote_step: Decimal;
  /** Smallest value of an order in the quote currency. */
  min_notional: Decimal | null;
  /** Highest leverage. */
  max_leverage: number | null;
  /**
   * Whether the instrument trades normally. When it does not, only orders that reduce
   * a position are sent.
   */
  active: boolean;
}

/** Multiples of one tick. */
export interface PriceTickRule {
  type: "tick";
  /** The tick. */
  tick: Decimal;
}

/** A number of significant digits. Whole numbers are always accepted. */
export interface PriceSignificantDigitsRule {
  type: "significant_digits";
  /** Significant digits. */
  digits: number;
  /** Most digits after the point. */
  max_decimals: number;
}

/** The tick depends on the price. */
export interface PriceBandsRule {
  type: "bands";
  /** Bands, from the lowest price up. */
  bands: PriceBand[];
}

/** Which prices an instrument accepts. */
export type PriceRule =
  | PriceTickRule
  | PriceSignificantDigitsRule
  | PriceBandsRule;

/** The tick of prices from `from` up to the next band. */
export interface PriceBand {
  /** Lowest price of the band. */
  from: Decimal;
  /** Tick inside the band. */
  tick: Decimal;
}

/** Prices and 24-hour statistics of an instrument. */
export interface Ticker {
  /** Unified symbol. */
  symbol: string;
  /** Price of the last trade. */
  last: Decimal | null;
  /** Best bid. */
  bid: Decimal | null;
  /** Best ask. */
  ask: Decimal | null;
  /** Mark price. */
  mark: Decimal | null;
  /** Index price. */
  index: Decimal | null;
  /** Highest price in 24 hours. */
  high_24h: Decimal | null;
  /** Lowest price in 24 hours. */
  low_24h: Decimal | null;
  /**
   * Price 24 hours ago. Some exchanges send only the change since then. The price is
   * worked out from it there, and is as exact as that change.
   */
  open_24h: Decimal | null;
  /**
   * Traded size in 24 hours, in base coins. A trade counts once, not once for the
   * buyer and once for the seller.
   */
  volume_24h: Decimal | null;
  /** Traded value in 24 hours, in the quote currency. */
  turnover_24h: Decimal | null;
  /** Time of the values. */
  ts_us: number | null;
}

/** Order book. */
export interface OrderBook {
  /** Unified symbol. */
  symbol: string;
  /** Bids, highest first. */
  bids: BookLevel[];
  /** Asks, lowest first. */
  asks: BookLevel[];
  /** Update number of the exchange. */
  sequence: string | null;
  /** Time of the snapshot. */
  ts_us: number | null;
}

/** One price level of a book. */
export interface BookLevel {
  /** Price. */
  price: Decimal;
  /** Size at the price. */
  quantity: Decimal;
}

/**
 * Candlestick interval.
 *
 * An exchange without candles of a length answers with the error `unsupported`.
 */
export type Interval =
  | "1m"
  | "3m"
  | "5m"
  | "15m"
  | "30m"
  | "1h"
  | "2h"
  | "4h"
  | "6h"
  | "12h"
  | "1d"
  | "1w";

/** One candle. */
export interface Candle {
  /** Start of the candle. */
  open_us: number;
  /** First price. */
  open: Decimal;
  /** Highest price. */
  high: Decimal;
  /** Lowest price. */
  low: Decimal;
  /** Last price. */
  close: Decimal;
  /** Traded size in base coins. A trade counts once. */
  volume: Decimal;
  /** Traded value in the quote currency. */
  turnover: Decimal | null;
}

/** A trade of the public tape. */
export interface PublicTrade {
  /** Id of the exchange. */
  id: string | null;
  /** Unified symbol. */
  symbol: string;
  /** Price. */
  price: Decimal;
  /** Size. */
  quantity: Decimal;
  /** Side of the taker. */
  side: OrderSide;
  /** Time of the trade. */
  ts_us: number;
}

/** Order side (buy/sell). */
export type OrderSide =
  | "buy"
  | "sell";

/** A funding rate. */
export interface FundingRate {
  /** Unified symbol. */
  symbol: string;
  /** Rate of one interval: 0.0001 is 0.01%. */
  rate: Decimal;
  /** When the rate is or was paid. */
  funding_us: number;
  /** Time between two payments. */
  interval_us: number | null;
}

/** Open interest of a perpetual. */
export interface OpenInterest {
  /** Unified symbol. */
  symbol: string;
  /** Open size. A long position and the short one against it count once. */
  quantity: Decimal;
  /** Open value in the quote currency. */
  value: Decimal | null;
  /** Time of the value. */
  ts_us: number | null;
}

/** Money of an account. */
export interface Balances {
  /** Coins with a balance. */
  assets: AssetBalance[];
  /** Value of the account with open profit, when the exchange counts it. */
  equity: Decimal | null;
  /** Margin a new position can use, when the exchange counts it. */
  available: Decimal | null;
  /** Currency of `equity` and `available`. */
  currency: string | null;
}

/** One coin of an account. */
export interface AssetBalance {
  /** Coin. */
  asset: string;
  /** Everything the account owns of it. */
  total: Decimal;
  /** What a new order can use. */
  available: Decimal;
}

/** An open position. */
export interface Position {
  /** Unified symbol. */
  symbol: string;
  /** Long or short. */
  side: PositionSide;
  /** Size, always positive. */
  quantity: Decimal;
  /** Average entry price. */
  entry_price: Decimal | null;
  /** Mark price. */
  mark_price: Decimal | null;
  /** Liquidation price. */
  liquidation_price: Decimal | null;
  /** Leverage. */
  leverage: Decimal | null;
  /** Cross or isolated. */
  margin_mode: MarginMode | null;
  /** Margin of the position, in the settlement currency. */
  margin: Decimal | null;
  /** Open profit, in the settlement currency. */
  unrealized_pnl: Decimal | null;
  /** Whether the account can hold a long and a short at once. */
  hedged: boolean;
  /** Time of the last change. */
  updated_us: number | null;
}

/** Position side. */
export type PositionSide =
  | "long"
  | "short";

/** Margin mode. */
export type MarginMode =
  | "cross"
  | "isolated";

/** Whether an account holds one position per instrument or two. */
export type PositionMode =
  /** One position: a sell reduces a long. */
  | "one_way"
  /** A long and a short side by side. */
  | "hedge";

/** An order to place. Give its size as `quantity` or as `quote_quantity`. */
export interface OrderRequest {
  /** Symbol: `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual. */
  symbol: string;
  /** Buy or sell. */
  side: OrderSide;
  /** Type. */
  order_type: OrderType;
  /**
   * Size in base coins, never in contracts. On inverse perpetuals it is in the quote
   * currency. It is rounded down to the step of the instrument.
   */
  quantity?: Decimal | number | null | undefined;
  /** Size as a value in the quote currency. */
  quote_quantity?: Decimal | number | null | undefined;
  /** Limit price. A buy price is rounded down and a sell price up. */
  price?: Decimal | number | null | undefined;
  /** Trigger price of a stop or a take profit order. */
  trigger_price?: Decimal | number | null | undefined;
  /**
   * Which price sets off the trigger. Without it the exchange chooses: the first of
   * `trigger_by` in its order rules.
   */
  trigger_by?: TriggerBy | null | undefined;
  /** How long the order lives. Without it, until cancelled. */
  time_in_force?: TimeInForce | null | undefined;
  /** Only reduce a position, never open one. */
  reduce_only?: boolean | undefined;
  /** The position to act on when the account holds a long and a short. */
  position_side?: PositionSide | null | undefined;
  /** Take profit of the new position. */
  take_profit?: ExitTrigger | null | undefined;
  /** Stop loss of the new position. */
  stop_loss?: ExitTrigger | null | undefined;
  /**
   * Your id of the order. Without one the library makes it, where the exchange takes
   * one.
   */
  client_order_id?: string | null | undefined;
  /** Leverage of this order, where the exchange takes one with it. */
  leverage?: number | null | undefined;
}

/** A take profit or a stop loss. */
export interface ExitTrigger {
  /** Price that sets it off. */
  trigger_price: Decimal | number;
  /** Limit price of the exit. Without one it leaves at the market price. */
  order_price?: Decimal | number | null | undefined;
  /** Which price is watched. Without it the exchange chooses. */
  trigger_by?: TriggerBy | null | undefined;
}

/** An order after its checks and rounding. Nothing was sent. */
export interface PreparedOrder {
  /** Unified symbol. */
  symbol: string;
  /** Buy or sell. */
  side: OrderSide;
  /** Type. */
  order_type: OrderType;
  /** Rounded size in coins. Null when the order is sent as a value. */
  quantity: Decimal | null;
  /** Rounded value in the quote currency. Only for a spot market order. */
  quote_quantity: Decimal | null;
  /** Rounded limit price. Present for limit types only. */
  price: Decimal | null;
  /** Rounded trigger price. Present for stop and take profit types only. */
  trigger_price: Decimal | null;
  /** Which price sets off the trigger. */
  trigger_by: TriggerBy;
  /** How long the order lives. */
  time_in_force: TimeInForce;
  /** Only reduce a position. */
  reduce_only: boolean;
  /** The position of a hedged account. */
  position_side: PositionSide | null;
  /** Take profit. */
  take_profit: PreparedExit | null;
  /** Stop loss. */
  stop_loss: PreparedExit | null;
  /** Your id of the order. */
  client_order_id: string | null;
  /** Leverage of this order. */
  leverage: number | null;
}

/** A take profit or a stop loss after rounding. */
export interface PreparedExit {
  /** Price that sets it off. */
  trigger_price: Decimal;
  /** Limit price of the exit. Null to leave at the market price. */
  order_price: Decimal | null;
  /** Which price is watched. */
  trigger_by: TriggerBy;
}

/** The answer to a placed order. */
export interface OrderAck {
  /** Id of the exchange. */
  order_id: string;
  /** Your id, as it was sent. Null when the exchange takes none. */
  client_order_id: string | null;
  /** Unified symbol. */
  symbol: string;
  /** Side. */
  side: OrderSide;
  /**
   * Status in the answer. `pending` when the answer has none: the order is taken,
   * whether it filled is not known yet.
   */
  status: OrderStatus;
  /** Size that was sent, in coins. */
  quantity: Decimal | null;
  /** Size filled so far, when the answer says it. */
  filled: Decimal | null;
  /** Average price of the fills, when the answer says it. */
  avg_price: Decimal | null;
  /** What became of the take profit. */
  take_profit: ExitLeg;
  /** What became of the stop loss. */
  stop_loss: ExitLeg;
  /** Time of the exchange. */
  ts_us: number | null;
}

/** Order status. */
export type OrderStatus =
  /** Order is pending (submitted but not yet accepted by exchange). */
  | "pending"
  /** Order is created but not yet filled. */
  | "new"
  /** Order is partially filled. */
  | "partially_filled"
  /** Order is fully filled. */
  | "filled"
  /** Order was cancelled. */
  | "cancelled"
  /** Order was rejected. */
  | "rejected"
  /** Order expired. */
  | "expired"
  /**
   * The exchange sent a status this version does not know. The order may still be
   * open: ask the exchange before acting on it.
   */
  | "unknown";

/** Not asked for. */
export interface ExitNotRequestedLeg {
  type: "not_requested";
}

/** Part of the order itself. */
export interface ExitAttachedLeg {
  type: "attached";
}

/** A separate order. */
export interface ExitPlacedLeg {
  type: "placed";
  /** Its id. */
  order_id: string;
}

/** Not placed. The position is open without it. */
export interface ExitFailedLeg {
  type: "failed";
  /** Why. */
  error: ErrorInfo;
}

/** What became of a take profit or a stop loss. */
export type ExitLeg =
  | ExitNotRequestedLeg
  | ExitAttachedLeg
  | ExitPlacedLeg
  | ExitFailedLeg;

/** The ids of an order after it was changed. */
export interface EditAck {
  /** Id of the exchange. It is a new one where the exchange replaces the order. */
  order_id: string;
  /** Id of the client, when the answer or the call named it. */
  client_order_id: string | null;
  /** Time of the exchange. */
  ts_us: number | null;
}

/** State of an order. */
export interface Order {
  /** Id of the exchange. */
  order_id: string;
  /** Id given by the client. */
  client_order_id: string | null;
  /** Unified symbol. */
  symbol: string;
  /** Side. */
  side: OrderSide;
  /** Type, when the library has a name for it. */
  order_type: OrderType | null;
  /** Status. `unknown` when the library has no name for it. */
  status: OrderStatus;
  /** Status as the exchange sent it. */
  raw_status: string;
  /** Limit price. */
  price: Decimal | null;
  /** Trigger price. */
  trigger_price: Decimal | null;
  /** Ordered size. */
  quantity: Decimal | null;
  /** Ordered amount, for an order given in the quote currency. */
  quote_quantity: Decimal | null;
  /** Filled size. */
  filled: Decimal;
  /** Average price of the fills. */
  avg_price: Decimal | null;
  /** Fee so far. */
  fee: Fee | null;
  /** How long the order lives. */
  time_in_force: TimeInForce | null;
  /** Whether it can only reduce a position. */
  reduce_only: boolean;
  /** Creation time. */
  created_us: number | null;
  /** Time of the last change. */
  updated_us: number | null;
}

/** A fee. */
export interface Fee {
  /** Amount paid. Negative for a rebate. */
  amount: Decimal;
  /** Coin it was paid in. */
  asset: string;
}

/** One execution of an order. */
export interface Fill {
  /** Id of the execution. */
  fill_id: string;
  /** Order it belongs to. */
  order_id: string;
  /** Client id of the order. */
  client_order_id: string | null;
  /** Unified symbol. */
  symbol: string;
  /** Side of the order. */
  side: OrderSide;
  /** Price. */
  price: Decimal;
  /** Size. */
  quantity: Decimal;
  /** Fee. */
  fee: Fee | null;
  /** Whether the order was in the book. */
  is_maker: boolean | null;
  /** Time of the execution. */
  ts_us: number;
}

/** One order sent to close a position. It has either `order` or `error`. */
export interface ClosedPosition {
  /** Side of the position. */
  side: PositionSide;
  /** Size the order closes. */
  quantity: Decimal;
  /** The placed order. */
  order: OrderAck | null;
  /** Why the order was not placed. The position may still be open. */
  error: ErrorInfo | null;
}

/** A position to open from an amount of margin. */
export interface EntryRequest {
  /** Symbol: `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual. */
  symbol: string;
  /** Long or short. */
  side: PositionSide;
  /** Margin in the settlement currency. The position is worth margin times leverage. */
  margin: Decimal | number;
  /** Leverage. 1 on spot. */
  leverage: number;
  /** Take profit, in percent of price movement from the entry. */
  take_profit_percent?: Decimal | number | null | undefined;
  /** Stop loss, in percent of price movement from the entry. */
  stop_loss_percent?: Decimal | number | null | undefined;
  /** Price to work with. Without one the ticker is read first. */
  reference_price?: Decimal | number | null | undefined;
  /** Your id of the order. */
  client_order_id?: string | null | undefined;
}

/** An order changed. */
export interface AccountOrderEvent {
  type: "order";
  /** The order. */
  order: Order;
}

/** An order was executed, in part or in full. */
export interface AccountFillEvent {
  type: "fill";
  /** The execution. */
  fill: Fill;
}

/**
 * The connection was lost and is back. Events in between are gone: read open orders
 * and positions again.
 */
export interface AccountReconnectedEvent {
  type: "reconnected";
}

/** A message could not be read. The connection stays open. */
export interface AccountUnreadableEvent {
  type: "unreadable";
  /** Why. */
  error: ErrorInfo;
}

/** The stream ended and will not come back. This is its last event. */
export interface AccountClosedEvent {
  type: "closed";
  /** Why. */
  error: ErrorInfo;
}

/** An event of an account. */
export type AccountEvent =
  | AccountOrderEvent
  | AccountFillEvent
  | AccountReconnectedEvent
  | AccountUnreadableEvent
  | AccountClosedEvent;

/** A trade. */
export interface MarketTradeEvent {
  type: "trade";
  /** Unified symbol. */
  symbol: string;
  /** Id of the exchange, unique for the symbol. */
  trade_id: string;
  /** Price. */
  price: Decimal;
  /** Size in base coins. */
  quantity: Decimal;
  /** Side of the taker. */
  taker_side: TakerSide;
  /** Time of the exchange. */
  ts_us: number;
  /** Time the message arrived. */
  received_us: number;
}

/** The order book, whole or changed. A level with the size 0 is gone. */
export interface MarketBookEvent {
  type: "book";
  /** Unified symbol. */
  symbol: string;
  /** `snapshot` replaces the book, `delta` changes it. */
  kind: BookUpdateKind;
  /** Bids. The size is the new one, not a difference. */
  bids: BookLevel[];
  /** Asks. The size is the new one, not a difference. */
  asks: BookLevel[];
  /** Number of the first change in this message. */
  first_sequence: string | null;
  /** Number of the last change in this message. */
  last_sequence: string | null;
  /** Number of the message before this one. */
  previous_sequence: string | null;
  /** Time of the exchange. */
  ts_us: number;
  /** Time the message arrived. */
  received_us: number;
}

/**
 * Part of the book is lost. Drop your copy: the next book event of the symbol is a
 * snapshot.
 */
export interface MarketGapEvent {
  type: "gap";
  /** Unified symbol. */
  symbol: string;
}

/** The connection was lost and is back. Trades in between may be missing. */
export interface MarketReconnectedEvent {
  type: "reconnected";
  /** Time of the new connection. */
  received_us: number;
}

/** An event of a market. */
export type MarketEvent =
  | MarketTradeEvent
  | MarketBookEvent
  | MarketGapEvent
  | MarketReconnectedEvent;

/** Aggressor (taker) side of a public trade. */
export type TakerSide =
  | "buy"
  | "sell"
  | "unknown";

/** Whether a book message replaces the book or patches it. */
export type BookUpdateKind =
  /** Full replacement of the local book (initial sync or venue resend). */
  | "snapshot"
  /** Incremental change. A level with `quantity == 0.0` is removed. */
  | "delta";
