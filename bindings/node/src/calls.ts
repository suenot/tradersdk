// Written by tradersdk-bindgen. Do not edit: run `cargo run -p tradersdk-bindgen`.

import { Connection, type Stream } from "./runtime.js";
import type {
  AccountEvent,
  Balances,
  Candle,
  ClosedPosition,
  Credentials,
  Decimal,
  EditAck,
  EntryRequest,
  ExchangeName,
  Fill,
  FundingRate,
  Instrument,
  Interval,
  MarginMode,
  MarketEvent,
  MarketType,
  OpenInterest,
  Order,
  OrderAck,
  OrderBook,
  OrderRequest,
  Partner,
  Position,
  PositionMode,
  PositionSide,
  PreparedOrder,
  PublicTrade,
  Ticker,
} from "./types.js";

export interface ExchangeOptions {
  /** API key of an account. Public calls work without one. */
  credentials?: Credentials | null | undefined;
  /** Use the test environment. An exchange without one is an error. */
  testnet?: boolean | undefined;
  /** Scheme and host to use instead of the REST host of the exchange. */
  http_host?: string | null | undefined;
  /** Scheme and host to use instead of the WebSocket host of the exchange. */
  ws_host?: string | null | undefined;
  /** Broker for whom the exchange counts the orders. Only KuCoin reads it. */
  partner?: Partner | null | undefined;
}

export interface OrderBookOptions {
  /** Levels on each side. Default: 50. */
  depth?: number | undefined;
}

export interface CandlesOptions {
  /** Start of the first candle. Without it the last ones are returned. */
  since_us?: number | null | undefined;
  /** Most candles to return. Default: 100. */
  limit?: number | undefined;
}

export interface PublicTradesOptions {
  /** Most trades to return. Default: 100. */
  limit?: number | undefined;
}

export interface FundingHistoryOptions {
  /** The first entries from this time on. Without it the newest ones. */
  since_us?: number | null | undefined;
  /** Most entries to return. Default: 100. */
  limit?: number | undefined;
}

export interface OpenInterestHistoryOptions {
  /** The first entries from this time on. Without it the newest ones. */
  since_us?: number | null | undefined;
  /** Most entries to return. Default: 100. */
  limit?: number | undefined;
}

export interface PositionsOptions {
  /** Only this symbol. */
  symbol?: string | null | undefined;
}

export interface EditOrderOptions {
  /** Id of the exchange. Give this or `client_order_id`. */
  order_id?: string | null | undefined;
  /** Your id of the order. */
  client_order_id?: string | null | undefined;
  /** New total size, with the part already filled. */
  quantity?: Decimal | number | null | undefined;
  /** New limit price. */
  price?: Decimal | number | null | undefined;
}

export interface CancelOrderOptions {
  /** Id of the exchange. Give this or `client_order_id`. */
  order_id?: string | null | undefined;
  /** Your id of the order. */
  client_order_id?: string | null | undefined;
}

export interface CancelAllOrdersOptions {
  /** Only this symbol. */
  symbol?: string | null | undefined;
}

export interface OrderOptions {
  /** Id of the exchange. Give this or `client_order_id`. */
  order_id?: string | null | undefined;
  /** Your id of the order. */
  client_order_id?: string | null | undefined;
}

export interface OpenOrdersOptions {
  /** Only this symbol. */
  symbol?: string | null | undefined;
}

export interface OrderHistoryOptions {
  /** Only this symbol. Some exchanges need one. */
  symbol?: string | null | undefined;
  /** The first entries from this time on. Without it the newest ones. */
  since_us?: number | null | undefined;
  /** Most entries to return. Default: 100. */
  limit?: number | undefined;
}

export interface FillsOptions {
  /** Only this symbol. Some exchanges need one. */
  symbol?: string | null | undefined;
  /** The first entries from this time on. Without it the newest ones. */
  since_us?: number | null | undefined;
  /** Most entries to return. Default: 100. */
  limit?: number | undefined;
}

export interface ClosePositionOptions {
  /** Only this side of a hedged account. */
  side?: PositionSide | null | undefined;
}

export interface AccountEventsOptions {
  /** Events that wait for a slow reader. Default: 1024. */
  buffer?: number | undefined;
}

export interface MarketEventsOptions {
  /** Send trades. Default: true. */
  trades?: boolean | undefined;
  /** Send the order book: a snapshot, then changes. Default: true. */
  book?: boolean | undefined;
  /** Levels of the book. The nearest depth the exchange has is taken. */
  book_depth?: number | null | undefined;
  /** Events that wait for a slow reader. Default: 1024. */
  buffer?: number | undefined;
}

/** One market of one exchange. It connects when it is first used. */
export class Exchange extends Connection {
  /**
   * Nothing is sent yet. A wrong setting is an `ExchangeError` at once.
   *
   * @param name Name of the exchange, for example `bybit`.
   * @param marketType Spot or perpetual swaps.
   */
  constructor(name: ExchangeName, marketType: MarketType, options: ExchangeOptions = {}) {
    super({ ...options, name, market_type: marketType });
  }

  /** Clock of the exchange, in microseconds. */
  serverTime(): Promise<number> {
    return this._call("server_time", {});
  }

  /**
   * Reach the exchange with a public request. Returns its clock in microseconds, or
   * null where the answer has no time.
   */
  ping(): Promise<number | null> {
    return this._call("ping", {});
  }

  /** All instruments of this market, at most an hour old. */
  instruments(): Promise<Instrument[]> {
    return this._call("instruments", {});
  }

  /**
   * One instrument, by its unified symbol or the symbol of the exchange.
   *
   * @param symbol Unified symbol, or the symbol of the exchange.
   */
  instrument(symbol: string): Promise<Instrument> {
    return this._call("instrument", { symbol });
  }

  /**
   * Prices and 24-hour statistics.
   *
   * @param symbol Unified symbol, or the symbol of the exchange.
   */
  ticker(symbol: string): Promise<Ticker> {
    return this._call("ticker", { symbol });
  }

  /**
   * The best bid and ask with the fastest request that has them, and whatever else it
   * brings.
   *
   * @param symbol Unified symbol, or the symbol of the exchange.
   */
  bestPrices(symbol: string): Promise<Ticker> {
    return this._call("best_prices", { symbol });
  }

  /**
   * The best levels of the order book.
   *
   * @param symbol `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
   */
  orderBook(symbol: string, options: OrderBookOptions = {}): Promise<OrderBook> {
    return this._call("order_book", { ...options, symbol });
  }

  /**
   * Candles, oldest first.
   *
   * @param symbol `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
   * @param interval Length of a candle.
   */
  candles(symbol: string, interval: Interval, options: CandlesOptions = {}): Promise<Candle[]> {
    return this._call("candles", { ...options, symbol, interval });
  }

  /**
   * Last trades, oldest first.
   *
   * @param symbol `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
   */
  publicTrades(symbol: string, options: PublicTradesOptions = {}): Promise<PublicTrade[]> {
    return this._call("public_trades", { ...options, symbol });
  }

  /**
   * Next funding payment.
   *
   * @param symbol Unified symbol, or the symbol of the exchange.
   */
  fundingRate(symbol: string): Promise<FundingRate> {
    return this._call("funding_rate", { symbol });
  }

  /**
   * Past funding payments, oldest first.
   *
   * @param symbol `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
   */
  fundingHistory(symbol: string, options: FundingHistoryOptions = {}): Promise<FundingRate[]> {
    return this._call("funding_history", { ...options, symbol });
  }

  /**
   * Open interest now.
   *
   * @param symbol Unified symbol, or the symbol of the exchange.
   */
  openInterest(symbol: string): Promise<OpenInterest> {
    return this._call("open_interest", { symbol });
  }

  /**
   * Past open interest, oldest first.
   *
   * @param symbol `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
   * @param interval Time between two entries.
   */
  openInterestHistory(
    symbol: string,
    interval: Interval,
    options: OpenInterestHistoryOptions = {},
  ): Promise<OpenInterest[]> {
    return this._call("open_interest_history", { ...options, symbol, interval });
  }

  /** Money of the account. */
  balances(): Promise<Balances> {
    return this._call("balances", {});
  }

  /** Open positions of one symbol or of all. */
  positions(options: PositionsOptions = {}): Promise<Position[]> {
    return this._call("positions", { ...options });
  }

  /**
   * Set the leverage of a symbol. No error when it already has this value.
   *
   * Where the order rules list the contract under `leverage`, the exchange may keep no
   * such setting: it is then remembered for the next orders of this client only.
   *
   * @param symbol `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
   * @param leverage Leverage.
   */
  setLeverage(symbol: string, leverage: number): Promise<void> {
    return this._call("set_leverage", { symbol, leverage });
  }

  /**
   * Set cross or isolated margin. No error when it is already set.
   *
   * @param symbol `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
   * @param marginMode Cross or isolated.
   */
  setMarginMode(symbol: string, marginMode: MarginMode): Promise<void> {
    return this._call("set_margin_mode", { symbol, margin_mode: marginMode });
  }

  /**
   * Whether the account holds one position in this symbol or two. Most exchanges have
   * one mode for the whole account.
   *
   * @param symbol Unified symbol, or the symbol of the exchange.
   */
  positionMode(symbol: string): Promise<PositionMode> {
    return this._call("position_mode", { symbol });
  }

  /**
   * Change the position mode, for this symbol or for the whole account where the
   * exchange has one mode. No error when it is already set.
   *
   * @param symbol `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
   * @param positionMode One position per symbol, or a long and a short.
   */
  setPositionMode(symbol: string, positionMode: PositionMode): Promise<void> {
    return this._call("set_position_mode", { symbol, position_mode: positionMode });
  }

  /**
   * Open the connection that orders go over, and wait until it is ready.
   *
   * Call it once at the start. The connection stays open and comes back by itself.
   * Without this call the first order opens it and goes over HTTP, and so does every
   * order that finds it closed.
   */
  connectOrders(): Promise<void> {
    return this._call("connect_orders", {});
  }

  /**
   * Check and round an order without sending it.
   *
   * @param order The order.
   */
  prepareOrder(order: OrderRequest): Promise<PreparedOrder> {
    return this._call("prepare_order", { order });
  }

  /**
   * Place an order.
   *
   * The size is rounded down to the step of the instrument. A buy price is rounded
   * down and a sell price up. A take profit and a stop loss go with the order where
   * the exchange allows it. Elsewhere a market entry is followed by separate
   * reduce-only orders, and the answer says what became of each; a limit entry with
   * exits is refused there.
   *
   * After the error `outcome_unknown` the order may exist. Read it with `order` and
   * the client id from the error before trying again.
   *
   * @param order The order.
   */
  placeOrder(order: OrderRequest): Promise<OrderAck> {
    return this._call("place_order", { order });
  }

  /**
   * Change the size or the price of an open order.
   *
   * Use the ids of the answer from now on: some exchanges replace the order with a new
   * one.
   *
   * @param symbol `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
   */
  editOrder(symbol: string, options: EditOrderOptions = {}): Promise<EditAck> {
    return this._call("edit_order", { ...options, symbol });
  }

  /**
   * Cancel an order. The error `order_not_found` when it is not open.
   *
   * @param symbol `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
   */
  cancelOrder(symbol: string, options: CancelOrderOptions = {}): Promise<void> {
    return this._call("cancel_order", { ...options, symbol });
  }

  /** Cancel all open orders of one symbol or of all. */
  cancelAllOrders(options: CancelAllOrdersOptions = {}): Promise<void> {
    return this._call("cancel_all_orders", { ...options });
  }

  /**
   * State of an order.
   *
   * @param symbol `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
   */
  order(symbol: string, options: OrderOptions = {}): Promise<Order> {
    return this._call("order", { ...options, symbol });
  }

  /** Open orders of one symbol or of all. */
  openOrders(options: OpenOrdersOptions = {}): Promise<Order[]> {
    return this._call("open_orders", { ...options });
  }

  /** Finished orders, oldest first. */
  orderHistory(options: OrderHistoryOptions = {}): Promise<Order[]> {
    return this._call("order_history", { ...options });
  }

  /** Executions, oldest first. */
  fills(options: FillsOptions = {}): Promise<Fill[]> {
    return this._call("fills", { ...options });
  }

  /**
   * Close the position of a symbol at the market price: both sides of a hedged
   * account, or only `side`.
   *
   * The error `position_not_found` when there is nothing to close.
   *
   * @param symbol `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
   */
  closePosition(symbol: string, options: ClosePositionOptions = {}): Promise<ClosedPosition[]> {
    return this._call("close_position", { ...options, symbol });
  }

  /**
   * Set the leverage and open a position worth margin times leverage at the market
   * price.
   *
   * @param entry The position to open.
   */
  openPosition(entry: EntryRequest): Promise<OrderAck> {
    return this._call("open_position", { entry });
  }

  /** Order changes and executions of the account as they happen. */
  accountEvents(options: AccountEventsOptions = {}): Promise<Stream<AccountEvent>> {
    return this._stream("account_events", { ...options });
  }

  /**
   * Trades and order book changes as they happen. The stream connects after this call
   * returns, and again by itself. When the reader is slower than the market, events
   * wait and none is dropped. Prices and sizes are exact up to 15 digits.
   *
   * @param symbols Unified symbols, or the symbols of the exchange.
   */
  marketEvents(
    symbols: readonly string[],
    options: MarketEventsOptions = {},
  ): Promise<Stream<MarketEvent>> {
    return this._stream("market_events", { ...options, symbols });
  }
}
