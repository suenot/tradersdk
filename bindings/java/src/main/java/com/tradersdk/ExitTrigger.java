// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

import java.math.BigDecimal;

/**
 * A take profit or a stop loss.
 *
 * @param triggerPrice Price that sets it off.
 * @param orderPrice Limit price of the exit. Without one it leaves at the market price.
 * @param triggerBy Which price is watched. Without it the exchange chooses.
 */
public record ExitTrigger(BigDecimal triggerPrice, BigDecimal orderPrice, TriggerBy triggerBy) {
    /**
     * Sets only what must be given.
     *
     * @param triggerPrice Price that sets it off.
     */
    public ExitTrigger(BigDecimal triggerPrice) {
        this(triggerPrice, null, null);
    }

    /**
     * Copies this with another value.
     *
     * @param orderPrice Limit price of the exit. Without one it leaves at the market price.
     * @return the copy
     */
    public ExitTrigger withOrderPrice(BigDecimal orderPrice) {
        return new ExitTrigger(triggerPrice, orderPrice, triggerBy);
    }

    /**
     * Copies this with another value.
     *
     * @param triggerBy Which price is watched. Without it the exchange chooses.
     * @return the copy
     */
    public ExitTrigger withTriggerBy(TriggerBy triggerBy) {
        return new ExitTrigger(triggerPrice, orderPrice, triggerBy);
    }
}
