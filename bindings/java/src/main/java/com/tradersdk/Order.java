// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

import java.math.BigDecimal;

/**
 * State of an order.
 *
 * @param orderId Id of the exchange.
 * @param clientOrderId Id given by the client. Can be null.
 * @param symbol Unified symbol.
 * @param side Side.
 * @param orderType Type, when the library has a name for it. Can be null.
 * @param status Status. {@code unknown} when the library has no name for it.
 * @param rawStatus Status as the exchange sent it.
 * @param price Limit price. Can be null.
 * @param triggerPrice Trigger price. Can be null.
 * @param quantity Ordered size. Can be null.
 * @param quoteQuantity Ordered amount, for an order given in the quote currency. Can be null.
 * @param filled Filled size.
 * @param avgPrice Average price of the fills. Can be null.
 * @param fee Fee so far. Can be null.
 * @param timeInForce How long the order lives. Can be null.
 * @param reduceOnly Whether it can only reduce a position.
 * @param createdUs Creation time. Can be null.
 * @param updatedUs Time of the last change. Can be null.
 */
public record Order(
        String orderId,
        String clientOrderId,
        String symbol,
        OrderSide side,
        OrderType orderType,
        OrderStatus status,
        String rawStatus,
        BigDecimal price,
        BigDecimal triggerPrice,
        BigDecimal quantity,
        BigDecimal quoteQuantity,
        BigDecimal filled,
        BigDecimal avgPrice,
        Fee fee,
        TimeInForce timeInForce,
        boolean reduceOnly,
        Long createdUs,
        Long updatedUs) {}
