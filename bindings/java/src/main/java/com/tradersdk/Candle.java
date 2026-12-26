// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

import java.math.BigDecimal;

/**
 * One candle.
 *
 * @param openUs Start of the candle.
 * @param open First price.
 * @param high Highest price.
 * @param low Lowest price.
 * @param close Last price.
 * @param volume Traded size in base coins. A trade counts once.
 * @param turnover Traded value in the quote currency. Can be null.
 */
public record Candle(
        long openUs,
        BigDecimal open,
        BigDecimal high,
        BigDecimal low,
        BigDecimal close,
        BigDecimal volume,
        BigDecimal turnover) {}
