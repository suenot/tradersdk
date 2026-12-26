// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

import java.math.BigDecimal;

/**
 * The answer to a placed order.
 *
 * @param orderId Id of the exchange.
 * @param clientOrderId Your id, as it was sent. Null when the exchange takes none.
 * @param symbol Unified symbol.
 * @param side Side.
 * @param status Status in the answer. {@code pending} when the answer has none: the order is
 *     taken, whether it filled is not known yet.
 * @param quantity Size that was sent, in coins. Can be null.
 * @param filled Size filled so far, when the answer says it. Can be null.
 * @param avgPrice Average price of the fills, when the answer says it. Can be null.
 * @param takeProfit What became of the take profit.
 * @param stopLoss What became of the stop loss.
 * @param tsUs Time of the exchange. Can be null.
 */
public record OrderAck(
        String orderId,
        String clientOrderId,
        String symbol,
        OrderSide side,
        OrderStatus status,
        BigDecimal quantity,
        BigDecimal filled,
        BigDecimal avgPrice,
        ExitLeg takeProfit,
        ExitLeg stopLoss,
        Long tsUs) {}
