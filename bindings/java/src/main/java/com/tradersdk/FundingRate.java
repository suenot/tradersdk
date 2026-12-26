// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

import java.math.BigDecimal;

/**
 * A funding rate.
 *
 * @param symbol Unified symbol.
 * @param rate Rate of one interval: 0.0001 is 0.01%.
 * @param fundingUs When the rate is or was paid.
 * @param intervalUs Time between two payments. Can be null.
 */
public record FundingRate(String symbol, BigDecimal rate, long fundingUs, Long intervalUs) {}
