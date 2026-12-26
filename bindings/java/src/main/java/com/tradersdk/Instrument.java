// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

import java.math.BigDecimal;

/**
 * An instrument and the rules of its orders.
 *
 * @param symbol Unified symbol: {@code BTC/USDT} on spot, {@code BTC/USDT:USDT} for a
 *     perpetual.
 * @param nativeSymbol Symbol of the exchange.
 * @param nativeId Numeric or internal id, on exchanges that use one in requests. Can be null.
 * @param base Base coin.
 * @param quote Quote currency.
 * @param settle Settlement currency of a perpetual. Can be null.
 * @param marketType Spot or swap.
 * @param kind How sizes are counted.
 * @param contractSize Size of one contract, in the unit of sizes. 1 on spot.
 * @param priceRule Accepted prices.
 * @param qtyStep Sizes are multiples of this.
 * @param minQty Smallest size of an order. Can be null.
 * @param maxQty Largest size of a limit order. Can be null.
 * @param maxMarketQty Largest size of a market order, when it differs from {@code max_qty}. Can
 *     be null.
 * @param quoteStep Step of an amount given in the quote currency (spot market orders).
 * @param minNotional Smallest value of an order in the quote currency. Can be null.
 * @param maxLeverage Highest leverage. Can be null.
 * @param active Whether the instrument trades normally. When it does not, only orders that
 *     reduce a position are sent.
 */
public record Instrument(
        String symbol,
        String nativeSymbol,
        String nativeId,
        String base,
        String quote,
        String settle,
        MarketType marketType,
        InstrumentKind kind,
        BigDecimal contractSize,
        PriceRule priceRule,
        BigDecimal qtyStep,
        BigDecimal minQty,
        BigDecimal maxQty,
        BigDecimal maxMarketQty,
        BigDecimal quoteStep,
        BigDecimal minNotional,
        Integer maxLeverage,
        boolean active) {}
