// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

import java.math.BigDecimal;

/**
 * An open position.
 *
 * @param symbol Unified symbol.
 * @param side Long or short.
 * @param quantity Size, always positive.
 * @param entryPrice Average entry price. Can be null.
 * @param markPrice Mark price. Can be null.
 * @param liquidationPrice Liquidation price. Can be null.
 * @param leverage Leverage. Can be null.
 * @param marginMode Cross or isolated. Can be null.
 * @param margin Margin of the position, in the settlement currency. Can be null.
 * @param unrealizedPnl Open profit, in the settlement currency. Can be null.
 * @param hedged Whether the account can hold a long and a short at once.
 * @param updatedUs Time of the last change. Can be null.
 */
public record Position(
        String symbol,
        PositionSide side,
        BigDecimal quantity,
        BigDecimal entryPrice,
        BigDecimal markPrice,
        BigDecimal liquidationPrice,
        BigDecimal leverage,
        MarginMode marginMode,
        BigDecimal margin,
        BigDecimal unrealizedPnl,
        boolean hedged,
        Long updatedUs) {}
