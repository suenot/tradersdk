// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

import java.math.BigDecimal;

/**
 * Prices and 24-hour statistics of an instrument.
 *
 * @param symbol Unified symbol.
 * @param last Price of the last trade. Can be null.
 * @param bid Best bid. Can be null.
 * @param ask Best ask. Can be null.
 * @param mark Mark price. Can be null.
 * @param index Index price. Can be null.
 * @param high24h Highest price in 24 hours. Can be null.
 * @param low24h Lowest price in 24 hours. Can be null.
 * @param open24h Price 24 hours ago. Some exchanges send only the change since then. The price
 *     is worked out from it there, and is as exact as that change. Can be null.
 * @param volume24h Traded size in 24 hours, in base coins. A trade counts once, not once for
 *     the buyer and once for the seller. Can be null.
 * @param turnover24h Traded value in 24 hours, in the quote currency. Can be null.
 * @param tsUs Time of the values. Can be null.
 */
public record Ticker(
        String symbol,
        BigDecimal last,
        BigDecimal bid,
        BigDecimal ask,
        BigDecimal mark,
        BigDecimal index,
        BigDecimal high24h,
        BigDecimal low24h,
        BigDecimal open24h,
        BigDecimal volume24h,
        BigDecimal turnover24h,
        Long tsUs) {}
