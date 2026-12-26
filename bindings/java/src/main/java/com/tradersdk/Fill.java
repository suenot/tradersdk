// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

import java.math.BigDecimal;

/**
 * One execution of an order.
 *
 * @param fillId Id of the execution.
 * @param orderId Order it belongs to.
 * @param clientOrderId Client id of the order. Can be null.
 * @param symbol Unified symbol.
 * @param side Side of the order.
 * @param price Price.
 * @param quantity Size.
 * @param fee Fee. Can be null.
 * @param isMaker Whether the order was in the book. Can be null.
 * @param tsUs Time of the execution.
 */
public record Fill(
        String fillId,
        String orderId,
        String clientOrderId,
        String symbol,
        OrderSide side,
        BigDecimal price,
        BigDecimal quantity,
        Fee fee,
        Boolean isMaker,
        long tsUs) {}
