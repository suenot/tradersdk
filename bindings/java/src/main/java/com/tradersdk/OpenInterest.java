// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

import java.math.BigDecimal;

/**
 * Open interest of a perpetual.
 *
 * @param symbol Unified symbol.
 * @param quantity Open size. A long position and the short one against it count once.
 * @param value Open value in the quote currency. Can be null.
 * @param tsUs Time of the value. Can be null.
 */
public record OpenInterest(String symbol, BigDecimal quantity, BigDecimal value, Long tsUs) {}
