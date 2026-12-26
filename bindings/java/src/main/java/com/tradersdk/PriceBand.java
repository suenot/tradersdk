// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

import java.math.BigDecimal;

/**
 * The tick of prices from {@code from} up to the next band.
 *
 * @param from Lowest price of the band.
 * @param tick Tick inside the band.
 */
public record PriceBand(BigDecimal from, BigDecimal tick) {}
