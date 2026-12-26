// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

import java.util.List;

/**
 * What an exchange can do.
 *
 * @param name Name of the exchange.
 * @param marketType Spot or perpetual swaps.
 * @param capabilities The supported calls. The others are refused and send nothing.
 * @param orderRules What an order can carry.
 */
public record ExchangeInfo(
        ExchangeName name,
        MarketType marketType,
        List<Capability> capabilities,
        OrderRules orderRules) {}
