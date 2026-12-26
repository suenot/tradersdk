// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

import java.math.BigDecimal;

/**
 * A position to open from an amount of margin.
 *
 * @param symbol {@code BTC/USDT} on spot, {@code BTC/USDT:USDT} for a perpetual.
 * @param side Long or short.
 * @param margin Margin in the settlement currency. The position is worth margin times leverage.
 * @param leverage Leverage. 1 on spot.
 * @param takeProfitPercent Take profit, in percent of price movement from the entry.
 * @param stopLossPercent Stop loss, in percent of price movement from the entry.
 * @param referencePrice Price to work with. Without one the ticker is read first.
 * @param clientOrderId Your id of the order.
 */
public record EntryRequest(
        String symbol,
        PositionSide side,
        BigDecimal margin,
        int leverage,
        BigDecimal takeProfitPercent,
        BigDecimal stopLossPercent,
        BigDecimal referencePrice,
        String clientOrderId) {
    /**
     * Sets only what must be given.
     *
     * @param symbol {@code BTC/USDT} on spot, {@code BTC/USDT:USDT} for a perpetual.
     * @param side Long or short.
     * @param margin Margin in the settlement currency. The position is worth margin times
     *     leverage.
     * @param leverage Leverage. 1 on spot.
     */
    public EntryRequest(String symbol, PositionSide side, BigDecimal margin, int leverage) {
        this(symbol, side, margin, leverage, null, null, null, null);
    }

    /**
     * Copies this with another value.
     *
     * @param takeProfitPercent Take profit, in percent of price movement from the entry.
     * @return the copy
     */
    public EntryRequest withTakeProfitPercent(BigDecimal takeProfitPercent) {
        return new EntryRequest(
                symbol,
                side,
                margin,
                leverage,
                takeProfitPercent,
                stopLossPercent,
                referencePrice,
                clientOrderId);
    }

    /**
     * Copies this with another value.
     *
     * @param stopLossPercent Stop loss, in percent of price movement from the entry.
     * @return the copy
     */
    public EntryRequest withStopLossPercent(BigDecimal stopLossPercent) {
        return new EntryRequest(
                symbol,
                side,
                margin,
                leverage,
                takeProfitPercent,
                stopLossPercent,
                referencePrice,
                clientOrderId);
    }

    /**
     * Copies this with another value.
     *
     * @param referencePrice Price to work with. Without one the ticker is read first.
     * @return the copy
     */
    public EntryRequest withReferencePrice(BigDecimal referencePrice) {
        return new EntryRequest(
                symbol,
                side,
                margin,
                leverage,
                takeProfitPercent,
                stopLossPercent,
                referencePrice,
                clientOrderId);
    }

    /**
     * Copies this with another value.
     *
     * @param clientOrderId Your id of the order.
     * @return the copy
     */
    public EntryRequest withClientOrderId(String clientOrderId) {
        return new EntryRequest(
                symbol,
                side,
                margin,
                leverage,
                takeProfitPercent,
                stopLossPercent,
                referencePrice,
                clientOrderId);
    }
}
