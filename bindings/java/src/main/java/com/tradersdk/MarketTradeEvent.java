// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

import java.math.BigDecimal;

/**
 * A trade.
 *
 * @param symbol Unified symbol.
 * @param tradeId Id of the exchange, unique for the symbol.
 * @param price Price.
 * @param quantity Size in base coins.
 * @param takerSide Side of the taker.
 * @param tsUs Time of the exchange.
 * @param receivedUs Time the message arrived.
 */
public record MarketTradeEvent(
        String symbol,
        String tradeId,
        BigDecimal price,
        BigDecimal quantity,
        TakerSide takerSide,
        long tsUs,
        long receivedUs) implements MarketEvent {}
