// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

import java.math.BigDecimal;

/**
 * Multiples of one tick.
 *
 * @param tick The tick.
 */
public record PriceTickRule(BigDecimal tick) implements PriceRule {}
