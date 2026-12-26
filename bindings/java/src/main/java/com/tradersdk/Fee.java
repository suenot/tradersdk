// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

import java.math.BigDecimal;

/**
 * A fee.
 *
 * @param amount Amount paid. Negative for a rebate.
 * @param asset Coin it was paid in.
 */
public record Fee(BigDecimal amount, String asset) {}
