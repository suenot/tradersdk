// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

import java.math.BigDecimal;

/**
 * An order after its checks and rounding. Nothing was sent.
 *
 * @param symbol Unified symbol.
 * @param side Buy or sell.
 * @param orderType Type.
 * @param quantity Rounded size in coins. Null when the order is sent as a value.
 * @param quoteQuantity Rounded value in the quote currency. Only for a spot market order. Can
 *     be null.
 * @param price Rounded limit price. Present for limit types only. Can be null.
 * @param triggerPrice Rounded trigger price. Present for stop and take profit types only. Can
 *     be null.
 * @param triggerBy Which price sets off the trigger.
 * @param timeInForce How long the order lives.
 * @param reduceOnly Only reduce a position.
 * @param positionSide The position of a hedged account. Can be null.
 * @param takeProfit Take profit. Can be null.
 * @param stopLoss Stop loss. Can be null.
 * @param clientOrderId Your id of the order. Can be null.
 * @param leverage Leverage of this order. Can be null.
 */
public record PreparedOrder(
        String symbol,
        OrderSide side,
        OrderType orderType,
        BigDecimal quantity,
        BigDecimal quoteQuantity,
        BigDecimal price,
        BigDecimal triggerPrice,
        TriggerBy triggerBy,
        TimeInForce timeInForce,
        boolean reduceOnly,
        PositionSide positionSide,
        PreparedExit takeProfit,
        PreparedExit stopLoss,
        String clientOrderId,
        Integer leverage) {}
