// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

import java.math.BigDecimal;

/**
 * A trade of the public tape.
 *
 * @param id Id of the exchange. Can be null.
 * @param symbol Unified symbol.
 * @param price Price.
 * @param quantity Size.
 * @param side Side of the taker.
 * @param tsUs Time of the trade.
 */
public record PublicTrade(
        String id,
        String symbol,
        BigDecimal price,
        BigDecimal quantity,
        OrderSide side,
        long tsUs) {}
