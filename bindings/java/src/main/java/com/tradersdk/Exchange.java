// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

import java.util.List;

/**
 * One market of one exchange. Any number of threads can use it at once.
 *
 * <p>Every call waits for its answer, and a virtual thread waits without holding a thread of the
 * system. Close the exchange to close its connections: a call under way still gets its answer, and
 * a subscription goes on until you close it too.
 */
public final class Exchange implements AutoCloseable {
    /** Version of this package and of the library that it loads. */
    public static final String VERSION = "0.13.0";

    private final Client client;

    /**
     * Sets up one market of one exchange. Nothing is sent yet.
     *
     * @param name Name of the exchange, for example {@code bybit}.
     * @param marketType Spot or perpetual swaps.
     * @throws ExchangeException when a setting is wrong
     */
    public Exchange(ExchangeName name, MarketType marketType) {
        this(name, marketType, new ExchangeOptions());
    }

    /**
     * Sets up one market of one exchange. Nothing is sent yet.
     *
     * @param name Name of the exchange, for example {@code bybit}.
     * @param marketType Spot or perpetual swaps.
     * @param options What can be left out.
     * @throws ExchangeException when a setting is wrong
     */
    public Exchange(ExchangeName name, MarketType marketType, ExchangeOptions options) {
        client = new Client(
                new Fields()
                        .set("name", name)
                        .set("market_type", marketType)
                        .set("credentials", options.credentials(), Wire::fields)
                        .set("testnet", options.testnet())
                        .set("http_host", options.httpHost())
                        .set("ws_host", options.wsHost())
                        .set("partner", options.partner(), Wire::fields));
    }

    /** What this exchange can do. */
    public ExchangeInfo info() {
        return client.info();
    }

    /** Closes the connections. A call under way still gets its answer. */
    @Override
    public void close() {
        client.close();
    }

    /**
     * Clock of the exchange, in microseconds.
     *
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted
     */
    public long serverTime() throws InterruptedException {
        return client.read(
                "server_time",
                new Fields(),
                Json::integer);
    }

    /**
     * Reach the exchange with a public request. Returns its clock in microseconds, or null where
     * the answer has no time.
     *
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted
     */
    public Long ping() throws InterruptedException {
        return client.read(
                "ping",
                new Fields(),
                Json::integer);
    }

    /**
     * All instruments of this market, at most an hour old.
     *
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted
     */
    public List<Instrument> instruments() throws InterruptedException {
        return client.read(
                "instruments",
                new Fields(),
                Json.list(Wire::instrument));
    }

    /**
     * One instrument, by its unified symbol or the symbol of the exchange.
     *
     * @param symbol Unified symbol, or the symbol of the exchange.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted
     */
    public Instrument instrument(String symbol) throws InterruptedException {
        return client.read(
                "instrument",
                new Fields().set("symbol", symbol),
                Wire::instrument);
    }

    /**
     * Prices and 24-hour statistics.
     *
     * @param symbol Unified symbol, or the symbol of the exchange.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted
     */
    public Ticker ticker(String symbol) throws InterruptedException {
        return client.read(
                "ticker",
                new Fields().set("symbol", symbol),
                Wire::ticker);
    }

    /**
     * The best bid and ask with the fastest request that has them, and whatever else it brings.
     *
     * @param symbol Unified symbol, or the symbol of the exchange.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted
     */
    public Ticker bestPrices(String symbol) throws InterruptedException {
        return client.read(
                "best_prices",
                new Fields().set("symbol", symbol),
                Wire::ticker);
    }

    /**
     * The best levels of the order book.
     *
     * @param symbol {@code BTC/USDT} on spot, {@code BTC/USDT:USDT} for a perpetual.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted
     */
    public OrderBook orderBook(String symbol) throws InterruptedException {
        return orderBook(symbol, new OrderBookOptions());
    }

    /**
     * The best levels of the order book.
     *
     * @param symbol {@code BTC/USDT} on spot, {@code BTC/USDT:USDT} for a perpetual.
     * @param options What can be left out.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted
     */
    public OrderBook orderBook(String symbol, OrderBookOptions options)
            throws InterruptedException {
        return client.read(
                "order_book",
                new Fields()
                        .set("symbol", symbol)
                        .set("depth", options.depth()),
                Wire::orderBook);
    }

    /**
     * Candles, oldest first.
     *
     * @param symbol {@code BTC/USDT} on spot, {@code BTC/USDT:USDT} for a perpetual.
     * @param interval Length of a candle.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted
     */
    public List<Candle> candles(String symbol, Interval interval) throws InterruptedException {
        return candles(symbol, interval, new CandlesOptions());
    }

    /**
     * Candles, oldest first.
     *
     * @param symbol {@code BTC/USDT} on spot, {@code BTC/USDT:USDT} for a perpetual.
     * @param interval Length of a candle.
     * @param options What can be left out.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted
     */
    public List<Candle> candles(String symbol, Interval interval, CandlesOptions options)
            throws InterruptedException {
        return client.read(
                "candles",
                new Fields()
                        .set("symbol", symbol)
                        .set("interval", interval)
                        .set("since_us", options.sinceUs())
                        .set("limit", options.limit()),
                Json.list(Wire::candle));
    }

    /**
     * Last trades, oldest first.
     *
     * @param symbol {@code BTC/USDT} on spot, {@code BTC/USDT:USDT} for a perpetual.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted
     */
    public List<PublicTrade> publicTrades(String symbol) throws InterruptedException {
        return publicTrades(symbol, new PublicTradesOptions());
    }

    /**
     * Last trades, oldest first.
     *
     * @param symbol {@code BTC/USDT} on spot, {@code BTC/USDT:USDT} for a perpetual.
     * @param options What can be left out.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted
     */
    public List<PublicTrade> publicTrades(String symbol, PublicTradesOptions options)
            throws InterruptedException {
        return client.read(
                "public_trades",
                new Fields()
                        .set("symbol", symbol)
                        .set("limit", options.limit()),
                Json.list(Wire::publicTrade));
    }

    /**
     * Next funding payment.
     *
     * @param symbol Unified symbol, or the symbol of the exchange.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted
     */
    public FundingRate fundingRate(String symbol) throws InterruptedException {
        return client.read(
                "funding_rate",
                new Fields().set("symbol", symbol),
                Wire::fundingRate);
    }

    /**
     * Past funding payments, oldest first.
     *
     * @param symbol {@code BTC/USDT} on spot, {@code BTC/USDT:USDT} for a perpetual.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted
     */
    public List<FundingRate> fundingHistory(String symbol) throws InterruptedException {
        return fundingHistory(symbol, new FundingHistoryOptions());
    }

    /**
     * Past funding payments, oldest first.
     *
     * @param symbol {@code BTC/USDT} on spot, {@code BTC/USDT:USDT} for a perpetual.
     * @param options What can be left out.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted
     */
    public List<FundingRate> fundingHistory(String symbol, FundingHistoryOptions options)
            throws InterruptedException {
        return client.read(
                "funding_history",
                new Fields()
                        .set("symbol", symbol)
                        .set("since_us", options.sinceUs())
                        .set("limit", options.limit()),
                Json.list(Wire::fundingRate));
    }

    /**
     * Open interest now.
     *
     * @param symbol Unified symbol, or the symbol of the exchange.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted
     */
    public OpenInterest openInterest(String symbol) throws InterruptedException {
        return client.read(
                "open_interest",
                new Fields().set("symbol", symbol),
                Wire::openInterest);
    }

    /**
     * Past open interest, oldest first.
     *
     * @param symbol {@code BTC/USDT} on spot, {@code BTC/USDT:USDT} for a perpetual.
     * @param interval Time between two entries.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted
     */
    public List<OpenInterest> openInterestHistory(String symbol, Interval interval)
            throws InterruptedException {
        return openInterestHistory(symbol, interval, new OpenInterestHistoryOptions());
    }

    /**
     * Past open interest, oldest first.
     *
     * @param symbol {@code BTC/USDT} on spot, {@code BTC/USDT:USDT} for a perpetual.
     * @param interval Time between two entries.
     * @param options What can be left out.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted
     */
    public List<OpenInterest> openInterestHistory(
            String symbol,
            Interval interval,
            OpenInterestHistoryOptions options) throws InterruptedException {
        return client.read(
                "open_interest_history",
                new Fields()
                        .set("symbol", symbol)
                        .set("interval", interval)
                        .set("since_us", options.sinceUs())
                        .set("limit", options.limit()),
                Json.list(Wire::openInterest));
    }

    /**
     * Money of the account.
     *
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted
     */
    public Balances balances() throws InterruptedException {
        return client.read(
                "balances",
                new Fields(),
                Wire::balances);
    }

    /**
     * Open positions of one symbol or of all.
     *
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted
     */
    public List<Position> positions() throws InterruptedException {
        return positions(new PositionsOptions());
    }

    /**
     * Open positions of one symbol or of all.
     *
     * @param options What can be left out.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted
     */
    public List<Position> positions(PositionsOptions options) throws InterruptedException {
        return client.read(
                "positions",
                new Fields().set("symbol", options.symbol()),
                Json.list(Wire::position));
    }

    /**
     * Set the leverage of a symbol. No error when it already has this value.
     *
     * <p>Where the order rules list the contract under {@code leverage}, the exchange may keep no
     * such setting: it is then remembered for the next orders of this client only.
     *
     * @param symbol {@code BTC/USDT} on spot, {@code BTC/USDT:USDT} for a perpetual.
     * @param leverage Leverage.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted before the call is sent.
     *     After that the answer is waited for
     */
    public void setLeverage(String symbol, int leverage) throws InterruptedException {
        client.write(
                "set_leverage",
                new Fields()
                        .set("symbol", symbol)
                        .set("leverage", leverage),
                Json::nothing);
    }

    /**
     * Set cross or isolated margin. No error when it is already set.
     *
     * @param symbol {@code BTC/USDT} on spot, {@code BTC/USDT:USDT} for a perpetual.
     * @param marginMode Cross or isolated.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted before the call is sent.
     *     After that the answer is waited for
     */
    public void setMarginMode(String symbol, MarginMode marginMode) throws InterruptedException {
        client.write(
                "set_margin_mode",
                new Fields()
                        .set("symbol", symbol)
                        .set("margin_mode", marginMode),
                Json::nothing);
    }

    /**
     * Whether the account holds one position in this symbol or two. Most exchanges have one mode
     * for the whole account.
     *
     * @param symbol Unified symbol, or the symbol of the exchange.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted
     */
    public PositionMode positionMode(String symbol) throws InterruptedException {
        return client.read(
                "position_mode",
                new Fields().set("symbol", symbol),
                Wire::positionMode);
    }

    /**
     * Change the position mode, for this symbol or for the whole account where the exchange has one
     * mode. No error when it is already set.
     *
     * @param symbol {@code BTC/USDT} on spot, {@code BTC/USDT:USDT} for a perpetual.
     * @param positionMode One position per symbol, or a long and a short.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted before the call is sent.
     *     After that the answer is waited for
     */
    public void setPositionMode(String symbol, PositionMode positionMode)
            throws InterruptedException {
        client.write(
                "set_position_mode",
                new Fields()
                        .set("symbol", symbol)
                        .set("position_mode", positionMode),
                Json::nothing);
    }

    /**
     * Open the connection that orders go over, and wait until it is ready.
     *
     * <p>Call it once at the start. The connection stays open and comes back by itself. Without
     * this call the first order opens it and goes over HTTP, and so does every order that finds it
     * closed.
     *
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted
     */
    public void connectOrders() throws InterruptedException {
        client.read(
                "connect_orders",
                new Fields(),
                Json::nothing);
    }

    /**
     * Check and round an order without sending it.
     *
     * @param order The order.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted
     */
    public PreparedOrder prepareOrder(OrderRequest order) throws InterruptedException {
        return client.read(
                "prepare_order",
                new Fields().set("order", order, Wire::fields),
                Wire::preparedOrder);
    }

    /**
     * Place an order.
     *
     * <p>The size is rounded down to the step of the instrument. A buy price is rounded down and a
     * sell price up. A take profit and a stop loss go with the order where the exchange allows it.
     * Elsewhere a market entry is followed by separate reduce-only orders, and the answer says what
     * became of each; a limit entry with exits is refused there.
     *
     * <p>After the error {@code outcome_unknown} the order may exist. Read it with {@code order}
     * and the client id from the error before trying again.
     *
     * @param order The order.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted before the call is sent.
     *     After that the answer is waited for
     */
    public OrderAck placeOrder(OrderRequest order) throws InterruptedException {
        return client.write(
                "place_order",
                new Fields().set("order", order, Wire::fields),
                Wire::orderAck);
    }

    /**
     * Change the size or the price of an open order.
     *
     * <p>Use the ids of the answer from now on: some exchanges replace the order with a new one.
     *
     * @param symbol {@code BTC/USDT} on spot, {@code BTC/USDT:USDT} for a perpetual.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted before the call is sent.
     *     After that the answer is waited for
     */
    public EditAck editOrder(String symbol) throws InterruptedException {
        return editOrder(symbol, new EditOrderOptions());
    }

    /**
     * Change the size or the price of an open order.
     *
     * <p>Use the ids of the answer from now on: some exchanges replace the order with a new one.
     *
     * @param symbol {@code BTC/USDT} on spot, {@code BTC/USDT:USDT} for a perpetual.
     * @param options What can be left out.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted before the call is sent.
     *     After that the answer is waited for
     */
    public EditAck editOrder(String symbol, EditOrderOptions options) throws InterruptedException {
        return client.write(
                "edit_order",
                new Fields()
                        .set("symbol", symbol)
                        .set("order_id", options.orderId())
                        .set("client_order_id", options.clientOrderId())
                        .set("quantity", options.quantity())
                        .set("price", options.price()),
                Wire::editAck);
    }

    /**
     * Cancel an order. The error {@code order_not_found} when it is not open.
     *
     * @param symbol {@code BTC/USDT} on spot, {@code BTC/USDT:USDT} for a perpetual.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted before the call is sent.
     *     After that the answer is waited for
     */
    public void cancelOrder(String symbol) throws InterruptedException {
        cancelOrder(symbol, new CancelOrderOptions());
    }

    /**
     * Cancel an order. The error {@code order_not_found} when it is not open.
     *
     * @param symbol {@code BTC/USDT} on spot, {@code BTC/USDT:USDT} for a perpetual.
     * @param options What can be left out.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted before the call is sent.
     *     After that the answer is waited for
     */
    public void cancelOrder(String symbol, CancelOrderOptions options) throws InterruptedException {
        client.write(
                "cancel_order",
                new Fields()
                        .set("symbol", symbol)
                        .set("order_id", options.orderId())
                        .set("client_order_id", options.clientOrderId()),
                Json::nothing);
    }

    /**
     * Cancel all open orders of one symbol or of all.
     *
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted before the call is sent.
     *     After that the answer is waited for
     */
    public void cancelAllOrders() throws InterruptedException {
        cancelAllOrders(new CancelAllOrdersOptions());
    }

    /**
     * Cancel all open orders of one symbol or of all.
     *
     * @param options What can be left out.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted before the call is sent.
     *     After that the answer is waited for
     */
    public void cancelAllOrders(CancelAllOrdersOptions options) throws InterruptedException {
        client.write(
                "cancel_all_orders",
                new Fields().set("symbol", options.symbol()),
                Json::nothing);
    }

    /**
     * State of an order.
     *
     * @param symbol {@code BTC/USDT} on spot, {@code BTC/USDT:USDT} for a perpetual.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted
     */
    public Order order(String symbol) throws InterruptedException {
        return order(symbol, new OrderOptions());
    }

    /**
     * State of an order.
     *
     * @param symbol {@code BTC/USDT} on spot, {@code BTC/USDT:USDT} for a perpetual.
     * @param options What can be left out.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted
     */
    public Order order(String symbol, OrderOptions options) throws InterruptedException {
        return client.read(
                "order",
                new Fields()
                        .set("symbol", symbol)
                        .set("order_id", options.orderId())
                        .set("client_order_id", options.clientOrderId()),
                Wire::order);
    }

    /**
     * Open orders of one symbol or of all.
     *
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted
     */
    public List<Order> openOrders() throws InterruptedException {
        return openOrders(new OpenOrdersOptions());
    }

    /**
     * Open orders of one symbol or of all.
     *
     * @param options What can be left out.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted
     */
    public List<Order> openOrders(OpenOrdersOptions options) throws InterruptedException {
        return client.read(
                "open_orders",
                new Fields().set("symbol", options.symbol()),
                Json.list(Wire::order));
    }

    /**
     * Finished orders, oldest first.
     *
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted
     */
    public List<Order> orderHistory() throws InterruptedException {
        return orderHistory(new OrderHistoryOptions());
    }

    /**
     * Finished orders, oldest first.
     *
     * @param options What can be left out.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted
     */
    public List<Order> orderHistory(OrderHistoryOptions options) throws InterruptedException {
        return client.read(
                "order_history",
                new Fields()
                        .set("symbol", options.symbol())
                        .set("since_us", options.sinceUs())
                        .set("limit", options.limit()),
                Json.list(Wire::order));
    }

    /**
     * Executions, oldest first.
     *
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted
     */
    public List<Fill> fills() throws InterruptedException {
        return fills(new FillsOptions());
    }

    /**
     * Executions, oldest first.
     *
     * @param options What can be left out.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted
     */
    public List<Fill> fills(FillsOptions options) throws InterruptedException {
        return client.read(
                "fills",
                new Fields()
                        .set("symbol", options.symbol())
                        .set("since_us", options.sinceUs())
                        .set("limit", options.limit()),
                Json.list(Wire::fill));
    }

    /**
     * Close the position of a symbol at the market price: both sides of a hedged account, or only
     * {@code side}.
     *
     * <p>The error {@code position_not_found} when there is nothing to close.
     *
     * @param symbol {@code BTC/USDT} on spot, {@code BTC/USDT:USDT} for a perpetual.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted before the call is sent.
     *     After that the answer is waited for
     */
    public List<ClosedPosition> closePosition(String symbol) throws InterruptedException {
        return closePosition(symbol, new ClosePositionOptions());
    }

    /**
     * Close the position of a symbol at the market price: both sides of a hedged account, or only
     * {@code side}.
     *
     * <p>The error {@code position_not_found} when there is nothing to close.
     *
     * @param symbol {@code BTC/USDT} on spot, {@code BTC/USDT:USDT} for a perpetual.
     * @param options What can be left out.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted before the call is sent.
     *     After that the answer is waited for
     */
    public List<ClosedPosition> closePosition(String symbol, ClosePositionOptions options)
            throws InterruptedException {
        return client.write(
                "close_position",
                new Fields()
                        .set("symbol", symbol)
                        .set("side", options.side()),
                Json.list(Wire::closedPosition));
    }

    /**
     * Set the leverage and open a position worth margin times leverage at the market price.
     *
     * @param entry The position to open.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted before the call is sent.
     *     After that the answer is waited for
     */
    public OrderAck openPosition(EntryRequest entry) throws InterruptedException {
        return client.write(
                "open_position",
                new Fields().set("entry", entry, Wire::fields),
                Wire::orderAck);
    }

    /**
     * Order changes and executions of the account as they happen. Close the subscription to end it.
     *
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted
     */
    public Subscription<AccountEvent> accountEvents() throws InterruptedException {
        return accountEvents(new AccountEventsOptions());
    }

    /**
     * Order changes and executions of the account as they happen. Close the subscription to end it.
     *
     * @param options What can be left out.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted
     */
    public Subscription<AccountEvent> accountEvents(AccountEventsOptions options)
            throws InterruptedException {
        return client.subscribe(
                "account_events",
                new Fields().set("buffer", options.buffer()),
                Wire::accountEvent);
    }

    /**
     * Trades and order book changes as they happen. The stream connects after this call returns,
     * and again by itself. When the reader is slower than the market, events wait and none is
     * dropped. Prices and sizes are exact up to 15 digits. Close the subscription to end it.
     *
     * @param symbols Unified symbols, or the symbols of the exchange.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted
     */
    public Subscription<MarketEvent> marketEvents(List<String> symbols)
            throws InterruptedException {
        return marketEvents(symbols, new MarketEventsOptions());
    }

    /**
     * Trades and order book changes as they happen. The stream connects after this call returns,
     * and again by itself. When the reader is slower than the market, events wait and none is
     * dropped. Prices and sizes are exact up to 15 digits. Close the subscription to end it.
     *
     * @param symbols Unified symbols, or the symbols of the exchange.
     * @param options What can be left out.
     * @throws ExchangeException when the exchange or the library refuses, or the exchange does
     *     not answer
     * @throws InterruptedException when the thread is interrupted
     */
    public Subscription<MarketEvent> marketEvents(
            List<String> symbols,
            MarketEventsOptions options) throws InterruptedException {
        return client.subscribe(
                "market_events",
                new Fields()
                        .set("symbols", symbols)
                        .set("trades", options.trades())
                        .set("book", options.book())
                        .set("book_depth", options.bookDepth())
                        .set("buffer", options.buffer()),
                Wire::marketEvent);
    }
}
