// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

import java.math.BigDecimal;

/**
 * A take profit or a stop loss after rounding.
 *
 * @param triggerPrice Price that sets it off.
 * @param orderPrice Limit price of the exit. Null to leave at the market price.
 * @param triggerBy Which price is watched.
 */
public record PreparedExit(BigDecimal triggerPrice, BigDecimal orderPrice, TriggerBy triggerBy) {}
