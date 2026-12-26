// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

import java.math.BigDecimal;

/**
 * An order to place. Give its size as {@code quantity} or as {@code quote_quantity}.
 *
 * @param symbol {@code BTC/USDT} on spot, {@code BTC/USDT:USDT} for a perpetual.
 * @param side Buy or sell.
 * @param orderType Type.
 * @param quantity Size in base coins, never in contracts. On inverse perpetuals it is in the
 *     quote currency. It is rounded down to the step of the instrument.
 * @param quoteQuantity Size as a value in the quote currency.
 * @param price Limit price. A buy price is rounded down and a sell price up.
 * @param triggerPrice Trigger price of a stop or a take profit order.
 * @param triggerBy Which price sets off the trigger. Without it the exchange chooses: the first
 *     of {@code trigger_by} in its order rules.
 * @param timeInForce How long the order lives. Without it, until cancelled.
 * @param reduceOnly Only reduce a position, never open one.
 * @param positionSide The position to act on when the account holds a long and a short.
 * @param takeProfit Take profit of the new position.
 * @param stopLoss Stop loss of the new position.
 * @param clientOrderId Your id of the order. Without one the library makes it, where the
 *     exchange takes one.
 * @param leverage Leverage of this order, where the exchange takes one with it.
 */
public record OrderRequest(
        String symbol,
        OrderSide side,
        OrderType orderType,
        BigDecimal quantity,
        BigDecimal quoteQuantity,
        BigDecimal price,
        BigDecimal triggerPrice,
        TriggerBy triggerBy,
        TimeInForce timeInForce,
        Boolean reduceOnly,
        PositionSide positionSide,
        ExitTrigger takeProfit,
        ExitTrigger stopLoss,
        String clientOrderId,
        Integer leverage) {
    /**
     * Sets only what must be given.
     *
     * @param symbol {@code BTC/USDT} on spot, {@code BTC/USDT:USDT} for a perpetual.
     * @param side Buy or sell.
     * @param orderType Type.
     */
    public OrderRequest(String symbol, OrderSide side, OrderType orderType) {
        this(
                symbol,
                side,
                orderType,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null);
    }

    /**
     * Copies this with another value.
     *
     * @param quantity Size in base coins, never in contracts. On inverse perpetuals it is in
     *     the quote currency. It is rounded down to the step of the instrument.
     * @return the copy
     */
    public OrderRequest withQuantity(BigDecimal quantity) {
        return new OrderRequest(
                symbol,
                side,
                orderType,
                quantity,
                quoteQuantity,
                price,
                triggerPrice,
                triggerBy,
                timeInForce,
                reduceOnly,
                positionSide,
                takeProfit,
                stopLoss,
                clientOrderId,
                leverage);
    }

    /**
     * Copies this with another value.
     *
     * @param quoteQuantity Size as a value in the quote currency.
     * @return the copy
     */
    public OrderRequest withQuoteQuantity(BigDecimal quoteQuantity) {
        return new OrderRequest(
                symbol,
                side,
                orderType,
                quantity,
                quoteQuantity,
                price,
                triggerPrice,
                triggerBy,
                timeInForce,
                reduceOnly,
                positionSide,
                takeProfit,
                stopLoss,
                clientOrderId,
                leverage);
    }

    /**
     * Copies this with another value.
     *
     * @param price Limit price. A buy price is rounded down and a sell price up.
     * @return the copy
     */
    public OrderRequest withPrice(BigDecimal price) {
        return new OrderRequest(
                symbol,
                side,
                orderType,
                quantity,
                quoteQuantity,
                price,
                triggerPrice,
                triggerBy,
                timeInForce,
                reduceOnly,
                positionSide,
                takeProfit,
                stopLoss,
                clientOrderId,
                leverage);
    }

    /**
     * Copies this with another value.
     *
     * @param triggerPrice Trigger price of a stop or a take profit order.
     * @return the copy
     */
    public OrderRequest withTriggerPrice(BigDecimal triggerPrice) {
        return new OrderRequest(
                symbol,
                side,
                orderType,
                quantity,
                quoteQuantity,
                price,
                triggerPrice,
                triggerBy,
                timeInForce,
                reduceOnly,
                positionSide,
                takeProfit,
                stopLoss,
                clientOrderId,
                leverage);
    }

    /**
     * Copies this with another value.
     *
     * @param triggerBy Which price sets off the trigger. Without it the exchange chooses: the
     *     first of {@code trigger_by} in its order rules.
     * @return the copy
     */
    public OrderRequest withTriggerBy(TriggerBy triggerBy) {
        return new OrderRequest(
                symbol,
                side,
                orderType,
                quantity,
                quoteQuantity,
                price,
                triggerPrice,
                triggerBy,
                timeInForce,
                reduceOnly,
                positionSide,
                takeProfit,
                stopLoss,
                clientOrderId,
                leverage);
    }

    /**
     * Copies this with another value.
     *
     * @param timeInForce How long the order lives. Without it, until cancelled.
     * @return the copy
     */
    public OrderRequest withTimeInForce(TimeInForce timeInForce) {
        return new OrderRequest(
                symbol,
                side,
                orderType,
                quantity,
                quoteQuantity,
                price,
                triggerPrice,
                triggerBy,
                timeInForce,
                reduceOnly,
                positionSide,
                takeProfit,
                stopLoss,
                clientOrderId,
                leverage);
    }

    /**
     * Copies this with another value.
     *
     * @param reduceOnly Only reduce a position, never open one.
     * @return the copy
     */
    public OrderRequest withReduceOnly(boolean reduceOnly) {
        return new OrderRequest(
                symbol,
                side,
                orderType,
                quantity,
                quoteQuantity,
                price,
                triggerPrice,
                triggerBy,
                timeInForce,
                reduceOnly,
                positionSide,
                takeProfit,
                stopLoss,
                clientOrderId,
                leverage);
    }

    /**
     * Copies this with another value.
     *
     * @param positionSide The position to act on when the account holds a long and a short.
     * @return the copy
     */
    public OrderRequest withPositionSide(PositionSide positionSide) {
        return new OrderRequest(
                symbol,
                side,
                orderType,
                quantity,
                quoteQuantity,
                price,
                triggerPrice,
                triggerBy,
                timeInForce,
                reduceOnly,
                positionSide,
                takeProfit,
                stopLoss,
                clientOrderId,
                leverage);
    }

    /**
     * Copies this with another value.
     *
     * @param takeProfit Take profit of the new position.
     * @return the copy
     */
    public OrderRequest withTakeProfit(ExitTrigger takeProfit) {
        return new OrderRequest(
                symbol,
                side,
                orderType,
                quantity,
                quoteQuantity,
                price,
                triggerPrice,
                triggerBy,
                timeInForce,
                reduceOnly,
                positionSide,
                takeProfit,
                stopLoss,
                clientOrderId,
                leverage);
    }

    /**
     * Copies this with another value.
     *
     * @param stopLoss Stop loss of the new position.
     * @return the copy
     */
    public OrderRequest withStopLoss(ExitTrigger stopLoss) {
        return new OrderRequest(
                symbol,
                side,
                orderType,
                quantity,
                quoteQuantity,
                price,
                triggerPrice,
                triggerBy,
                timeInForce,
                reduceOnly,
                positionSide,
                takeProfit,
                stopLoss,
                clientOrderId,
                leverage);
    }

    /**
     * Copies this with another value.
     *
     * @param clientOrderId Your id of the order. Without one the library makes it, where the
     *     exchange takes one.
     * @return the copy
     */
    public OrderRequest withClientOrderId(String clientOrderId) {
        return new OrderRequest(
                symbol,
                side,
                orderType,
                quantity,
                quoteQuantity,
                price,
                triggerPrice,
                triggerBy,
                timeInForce,
                reduceOnly,
                positionSide,
                takeProfit,
                stopLoss,
                clientOrderId,
                leverage);
    }

    /**
     * Copies this with another value.
     *
     * @param leverage Leverage of this order, where the exchange takes one with it.
     * @return the copy
     */
    public OrderRequest withLeverage(int leverage) {
        return new OrderRequest(
                symbol,
                side,
                orderType,
                quantity,
                quoteQuantity,
                price,
                triggerPrice,
                triggerBy,
                timeInForce,
                reduceOnly,
                positionSide,
                takeProfit,
                stopLoss,
                clientOrderId,
                leverage);
    }
}
