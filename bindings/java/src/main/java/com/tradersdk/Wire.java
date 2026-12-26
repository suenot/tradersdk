// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/** Reads what the library answers and writes what it takes. */
final class Wire {
    private Wire() {}

    static ExchangeName exchangeName(Object value) {
        return Json.word(ExchangeName.values(), value);
    }

    static MarketType marketType(Object value) {
        return Json.word(MarketType.values(), value);
    }

    static Fields fields(Credentials value) {
        return new Fields()
                .set("key", value.key())
                .set("secret", value.secret())
                .set("passphrase", value.passphrase());
    }

    static Fields fields(Partner value) {
        return new Fields()
                .set("id", value.id())
                .set("name", value.name())
                .set("key", value.key());
    }

    static ExchangeInfo exchangeInfo(Object value) {
        var from = (Fields) value;
        return new ExchangeInfo(
                from.get("name", Wire::exchangeName),
                from.get("market_type", Wire::marketType),
                from.get("capabilities", Json.list(Wire::capability)),
                from.get("order_rules", Wire::orderRules));
    }

    static Capability capability(Object value) {
        return Json.word(Capability.values(), value);
    }

    static OrderRules orderRules(Object value) {
        var from = (Fields) value;
        return new OrderRules(
                from.get("order_types", Json.list(Wire::orderType)),
                from.get("time_in_force", Json.list(Wire::timeInForce)),
                from.get("trigger_by", Json.list(Wire::triggerBy)),
                from.get("spot_market_buy", Wire::marketUnit),
                from.get("spot_market_sell", Wire::marketUnit),
                from.get("reduce_only", Json::flag),
                from.get("position_side", Json::flag),
                from.get("attached_exits", Json::flag),
                from.get("client_id", Wire::clientIdRule),
                from.get("leverage", Json.list(Wire::instrumentKind)));
    }

    static OrderType orderType(Object value) {
        return Json.word(OrderType.values(), value);
    }

    static TimeInForce timeInForce(Object value) {
        return Json.word(TimeInForce.values(), value);
    }

    static TriggerBy triggerBy(Object value) {
        return Json.word(TriggerBy.values(), value);
    }

    static MarketUnit marketUnit(Object value) {
        return Json.word(MarketUnit.values(), value);
    }

    static ClientIdRule clientIdRule(Object value) {
        var from = (Fields) value;
        return new ClientIdRule(
                from.get("format", Wire::clientIdFormat),
                from.get("max_len", Json::count),
                from.get("prefix", Json::text));
    }

    static ClientIdFormat clientIdFormat(Object value) {
        return Json.word(ClientIdFormat.values(), value);
    }

    static InstrumentKind instrumentKind(Object value) {
        return Json.word(InstrumentKind.values(), value);
    }

    static ErrorInfo errorInfo(Object value) {
        var from = (Fields) value;
        return new ErrorInfo(
                from.get("kind", Wire::errorKind),
                from.get("exchange", Json::text),
                from.get("code", Json::text),
                from.get("message", Json::text),
                from.get("client_order_id", Json::text),
                from.get("retry_after_us", Json::integer),
                from.get("retryable", Json::flag));
    }

    static ErrorKind errorKind(Object value) {
        return Json.word(ErrorKind.values(), value);
    }

    static Instrument instrument(Object value) {
        var from = (Fields) value;
        return new Instrument(
                from.get("symbol", Json::text),
                from.get("native", Json::text),
                from.get("native_id", Json::text),
                from.get("base", Json::text),
                from.get("quote", Json::text),
                from.get("settle", Json::text),
                from.get("market_type", Wire::marketType),
                from.get("kind", Wire::instrumentKind),
                from.get("contract_size", Json::decimal),
                from.get("price_rule", Wire::priceRule),
                from.get("qty_step", Json::decimal),
                from.get("min_qty", Json::decimal),
                from.get("max_qty", Json::decimal),
                from.get("max_market_qty", Json::decimal),
                from.get("quote_step", Json::decimal),
                from.get("min_notional", Json::decimal),
                from.get("max_leverage", Json::count),
                from.get("active", Json::flag));
    }

    static PriceRule priceRule(Object value) {
        var from = (Fields) value;
        var type = from.get("type", Json::text);
        return switch (type) {
            case "tick" -> new PriceTickRule(from.get("tick", Json::decimal));
            case "significant_digits" -> new PriceSignificantDigitsRule(
                    from.get("digits", Json::count),
                    from.get("max_decimals", Json::count));
            case "bands" -> new PriceBandsRule(from.get("bands", Json.list(Wire::priceBand)));
            default -> throw new IllegalStateException("unknown PriceRule: " + type);
        };
    }

    static PriceBand priceBand(Object value) {
        var from = (Fields) value;
        return new PriceBand(from.get("from", Json::decimal), from.get("tick", Json::decimal));
    }

    static Ticker ticker(Object value) {
        var from = (Fields) value;
        return new Ticker(
                from.get("symbol", Json::text),
                from.get("last", Json::decimal),
                from.get("bid", Json::decimal),
                from.get("ask", Json::decimal),
                from.get("mark", Json::decimal),
                from.get("index", Json::decimal),
                from.get("high_24h", Json::decimal),
                from.get("low_24h", Json::decimal),
                from.get("open_24h", Json::decimal),
                from.get("volume_24h", Json::decimal),
                from.get("turnover_24h", Json::decimal),
                from.get("ts_us", Json::integer));
    }

    static OrderBook orderBook(Object value) {
        var from = (Fields) value;
        return new OrderBook(
                from.get("symbol", Json::text),
                from.get("bids", Json.list(Wire::bookLevel)),
                from.get("asks", Json.list(Wire::bookLevel)),
                from.get("sequence", Json::sequence),
                from.get("ts_us", Json::integer));
    }

    static BookLevel bookLevel(Object value) {
        var from = (Fields) value;
        return new BookLevel(
                from.get("price", Json::decimal),
                from.get("quantity", Json::decimal));
    }

    static Candle candle(Object value) {
        var from = (Fields) value;
        return new Candle(
                from.get("open_us", Json::integer),
                from.get("open", Json::decimal),
                from.get("high", Json::decimal),
                from.get("low", Json::decimal),
                from.get("close", Json::decimal),
                from.get("volume", Json::decimal),
                from.get("turnover", Json::decimal));
    }

    static PublicTrade publicTrade(Object value) {
        var from = (Fields) value;
        return new PublicTrade(
                from.get("id", Json::text),
                from.get("symbol", Json::text),
                from.get("price", Json::decimal),
                from.get("quantity", Json::decimal),
                from.get("side", Wire::orderSide),
                from.get("ts_us", Json::integer));
    }

    static OrderSide orderSide(Object value) {
        return Json.word(OrderSide.values(), value);
    }

    static FundingRate fundingRate(Object value) {
        var from = (Fields) value;
        return new FundingRate(
                from.get("symbol", Json::text),
                from.get("rate", Json::decimal),
                from.get("funding_us", Json::integer),
                from.get("interval_us", Json::integer));
    }

    static OpenInterest openInterest(Object value) {
        var from = (Fields) value;
        return new OpenInterest(
                from.get("symbol", Json::text),
                from.get("quantity", Json::decimal),
                from.get("value", Json::decimal),
                from.get("ts_us", Json::integer));
    }

    static Balances balances(Object value) {
        var from = (Fields) value;
        return new Balances(
                from.get("assets", Json.list(Wire::assetBalance)),
                from.get("equity", Json::decimal),
                from.get("available", Json::decimal),
                from.get("currency", Json::text));
    }

    static AssetBalance assetBalance(Object value) {
        var from = (Fields) value;
        return new AssetBalance(
                from.get("asset", Json::text),
                from.get("total", Json::decimal),
                from.get("available", Json::decimal));
    }

    static Position position(Object value) {
        var from = (Fields) value;
        return new Position(
                from.get("symbol", Json::text),
                from.get("side", Wire::positionSide),
                from.get("quantity", Json::decimal),
                from.get("entry_price", Json::decimal),
                from.get("mark_price", Json::decimal),
                from.get("liquidation_price", Json::decimal),
                from.get("leverage", Json::decimal),
                from.get("margin_mode", Wire::marginMode),
                from.get("margin", Json::decimal),
                from.get("unrealized_pnl", Json::decimal),
                from.get("hedged", Json::flag),
                from.get("updated_us", Json::integer));
    }

    static PositionSide positionSide(Object value) {
        return Json.word(PositionSide.values(), value);
    }

    static MarginMode marginMode(Object value) {
        return Json.word(MarginMode.values(), value);
    }

    static PositionMode positionMode(Object value) {
        return Json.word(PositionMode.values(), value);
    }

    static Fields fields(OrderRequest value) {
        return new Fields()
                .set("symbol", value.symbol())
                .set("side", value.side())
                .set("order_type", value.orderType())
                .set("quantity", value.quantity())
                .set("quote_quantity", value.quoteQuantity())
                .set("price", value.price())
                .set("trigger_price", value.triggerPrice())
                .set("trigger_by", value.triggerBy())
                .set("time_in_force", value.timeInForce())
                .set("reduce_only", value.reduceOnly())
                .set("position_side", value.positionSide())
                .set("take_profit", value.takeProfit(), Wire::fields)
                .set("stop_loss", value.stopLoss(), Wire::fields)
                .set("client_order_id", value.clientOrderId())
                .set("leverage", value.leverage());
    }

    static Fields fields(ExitTrigger value) {
        return new Fields()
                .set("trigger_price", value.triggerPrice())
                .set("order_price", value.orderPrice())
                .set("trigger_by", value.triggerBy());
    }

    static PreparedOrder preparedOrder(Object value) {
        var from = (Fields) value;
        return new PreparedOrder(
                from.get("symbol", Json::text),
                from.get("side", Wire::orderSide),
                from.get("order_type", Wire::orderType),
                from.get("quantity", Json::decimal),
                from.get("quote_quantity", Json::decimal),
                from.get("price", Json::decimal),
                from.get("trigger_price", Json::decimal),
                from.get("trigger_by", Wire::triggerBy),
                from.get("time_in_force", Wire::timeInForce),
                from.get("reduce_only", Json::flag),
                from.get("position_side", Wire::positionSide),
                from.get("take_profit", Wire::preparedExit),
                from.get("stop_loss", Wire::preparedExit),
                from.get("client_order_id", Json::text),
                from.get("leverage", Json::count));
    }

    static PreparedExit preparedExit(Object value) {
        var from = (Fields) value;
        return new PreparedExit(
                from.get("trigger_price", Json::decimal),
                from.get("order_price", Json::decimal),
                from.get("trigger_by", Wire::triggerBy));
    }

    static OrderAck orderAck(Object value) {
        var from = (Fields) value;
        return new OrderAck(
                from.get("order_id", Json::text),
                from.get("client_order_id", Json::text),
                from.get("symbol", Json::text),
                from.get("side", Wire::orderSide),
                from.get("status", Wire::orderStatus),
                from.get("quantity", Json::decimal),
                from.get("filled", Json::decimal),
                from.get("avg_price", Json::decimal),
                from.get("take_profit", Wire::exitLeg),
                from.get("stop_loss", Wire::exitLeg),
                from.get("ts_us", Json::integer));
    }

    static OrderStatus orderStatus(Object value) {
        return Json.word(OrderStatus.values(), value);
    }

    static ExitLeg exitLeg(Object value) {
        var from = (Fields) value;
        var type = from.get("type", Json::text);
        return switch (type) {
            case "not_requested" -> new ExitNotRequestedLeg();
            case "attached" -> new ExitAttachedLeg();
            case "placed" -> new ExitPlacedLeg(from.get("order_id", Json::text));
            case "failed" -> new ExitFailedLeg(from.get("error", Wire::errorInfo));
            default -> throw new IllegalStateException("unknown ExitLeg: " + type);
        };
    }

    static EditAck editAck(Object value) {
        var from = (Fields) value;
        return new EditAck(
                from.get("order_id", Json::text),
                from.get("client_order_id", Json::text),
                from.get("ts_us", Json::integer));
    }

    static Order order(Object value) {
        var from = (Fields) value;
        return new Order(
                from.get("order_id", Json::text),
                from.get("client_order_id", Json::text),
                from.get("symbol", Json::text),
                from.get("side", Wire::orderSide),
                from.get("order_type", Wire::orderType),
                from.get("status", Wire::orderStatus),
                from.get("raw_status", Json::text),
                from.get("price", Json::decimal),
                from.get("trigger_price", Json::decimal),
                from.get("quantity", Json::decimal),
                from.get("quote_quantity", Json::decimal),
                from.get("filled", Json::decimal),
                from.get("avg_price", Json::decimal),
                from.get("fee", Wire::fee),
                from.get("time_in_force", Wire::timeInForce),
                from.get("reduce_only", Json::flag),
                from.get("created_us", Json::integer),
                from.get("updated_us", Json::integer));
    }

    static Fee fee(Object value) {
        var from = (Fields) value;
        return new Fee(from.get("amount", Json::decimal), from.get("asset", Json::text));
    }

    static Fill fill(Object value) {
        var from = (Fields) value;
        return new Fill(
                from.get("fill_id", Json::text),
                from.get("order_id", Json::text),
                from.get("client_order_id", Json::text),
                from.get("symbol", Json::text),
                from.get("side", Wire::orderSide),
                from.get("price", Json::decimal),
                from.get("quantity", Json::decimal),
                from.get("fee", Wire::fee),
                from.get("is_maker", Json::flag),
                from.get("ts_us", Json::integer));
    }

    static ClosedPosition closedPosition(Object value) {
        var from = (Fields) value;
        return new ClosedPosition(
                from.get("side", Wire::positionSide),
                from.get("quantity", Json::decimal),
                from.get("order", Wire::orderAck),
                from.get("error", Wire::errorInfo));
    }

    static Fields fields(EntryRequest value) {
        return new Fields()
                .set("symbol", value.symbol())
                .set("side", value.side())
                .set("margin", value.margin())
                .set("leverage", value.leverage())
                .set("take_profit_percent", value.takeProfitPercent())
                .set("stop_loss_percent", value.stopLossPercent())
                .set("reference_price", value.referencePrice())
                .set("client_order_id", value.clientOrderId());
    }

    static AccountEvent accountEvent(Object value) {
        var from = (Fields) value;
        var type = from.get("type", Json::text);
        return switch (type) {
            case "order" -> new AccountOrderEvent(from.get("order", Wire::order));
            case "fill" -> new AccountFillEvent(from.get("fill", Wire::fill));
            case "reconnected" -> new AccountReconnectedEvent();
            case "unreadable" -> new AccountUnreadableEvent(from.get("error", Wire::errorInfo));
            case "closed" -> new AccountClosedEvent(from.get("error", Wire::errorInfo));
            default -> throw new IllegalStateException("unknown AccountEvent: " + type);
        };
    }

    static MarketEvent marketEvent(Object value) {
        var from = (Fields) value;
        var type = from.get("type", Json::text);
        return switch (type) {
            case "trade" -> new MarketTradeEvent(
                    from.get("symbol", Json::text),
                    from.get("trade_id", Json::text),
                    from.get("price", Json::decimal),
                    from.get("quantity", Json::decimal),
                    from.get("taker_side", Wire::takerSide),
                    from.get("ts_us", Json::integer),
                    from.get("received_us", Json::integer));
            case "book" -> new MarketBookEvent(
                    from.get("symbol", Json::text),
                    from.get("kind", Wire::bookUpdateKind),
                    from.get("bids", Json.list(Wire::bookLevel)),
                    from.get("asks", Json.list(Wire::bookLevel)),
                    from.get("first_sequence", Json::sequence),
                    from.get("last_sequence", Json::sequence),
                    from.get("previous_sequence", Json::sequence),
                    from.get("ts_us", Json::integer),
                    from.get("received_us", Json::integer));
            case "gap" -> new MarketGapEvent(from.get("symbol", Json::text));
            case "reconnected" -> new MarketReconnectedEvent(
                    from.get("received_us", Json::integer));
            default -> throw new IllegalStateException("unknown MarketEvent: " + type);
        };
    }

    static TakerSide takerSide(Object value) {
        return Json.word(TakerSide.values(), value);
    }

    static BookUpdateKind bookUpdateKind(Object value) {
        return Json.word(BookUpdateKind.values(), value);
    }
}
