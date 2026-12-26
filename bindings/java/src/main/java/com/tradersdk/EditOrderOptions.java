// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

import java.math.BigDecimal;

/**
 * What can be left out. What you do not set is null.
 *
 * @param orderId Id of the exchange. Give this or {@code client_order_id}.
 * @param clientOrderId Your id of the order.
 * @param quantity New total size, with the part already filled.
 * @param price New limit price.
 */
public record EditOrderOptions(
        String orderId,
        String clientOrderId,
        BigDecimal quantity,
        BigDecimal price) {
    /** Sets only what must be given. */
    public EditOrderOptions() {
        this(null, null, null, null);
    }

    /**
     * Copies this with another value.
     *
     * @param orderId Id of the exchange. Give this or {@code client_order_id}.
     * @return the copy
     */
    public EditOrderOptions withOrderId(String orderId) {
        return new EditOrderOptions(orderId, clientOrderId, quantity, price);
    }

    /**
     * Copies this with another value.
     *
     * @param clientOrderId Your id of the order.
     * @return the copy
     */
    public EditOrderOptions withClientOrderId(String clientOrderId) {
        return new EditOrderOptions(orderId, clientOrderId, quantity, price);
    }

    /**
     * Copies this with another value.
     *
     * @param quantity New total size, with the part already filled.
     * @return the copy
     */
    public EditOrderOptions withQuantity(BigDecimal quantity) {
        return new EditOrderOptions(orderId, clientOrderId, quantity, price);
    }

    /**
     * Copies this with another value.
     *
     * @param price New limit price.
     * @return the copy
     */
    public EditOrderOptions withPrice(BigDecimal price) {
        return new EditOrderOptions(orderId, clientOrderId, quantity, price);
    }
}
