// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

import java.util.List;

/**
 * What an order of an exchange can carry.
 *
 * @param orderTypes Order types.
 * @param timeInForce Lifetimes of a limit order.
 * @param triggerBy Prices that can set off a trigger. The first is taken when an order names
 *     none.
 * @param spotMarketBuy Unit of a spot market buy.
 * @param spotMarketSell Unit of a spot market sell.
 * @param reduceOnly Whether an order can be limited to reducing a position.
 * @param positionSide Whether an order can name the long or the short of a hedged account.
 * @param attachedExits Whether an order can carry its take profit and stop loss.
 * @param clientId Your ids of orders. Null when the exchange takes none: an order that names
 *     one is then refused.
 * @param leverage Contracts whose orders carry their leverage. Elsewhere an order that names
 *     one is refused.
 */
public record OrderRules(
        List<OrderType> orderTypes,
        List<TimeInForce> timeInForce,
        List<TriggerBy> triggerBy,
        MarketUnit spotMarketBuy,
        MarketUnit spotMarketSell,
        boolean reduceOnly,
        boolean positionSide,
        boolean attachedExits,
        ClientIdRule clientId,
        List<InstrumentKind> leverage) {}
