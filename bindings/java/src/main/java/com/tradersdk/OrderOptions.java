// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/**
 * What can be left out. What you do not set is null.
 *
 * @param orderId Id of the exchange. Give this or {@code client_order_id}.
 * @param clientOrderId Your id of the order.
 */
public record OrderOptions(String orderId, String clientOrderId) {
    /** Sets only what must be given. */
    public OrderOptions() {
        this(null, null);
    }

    /**
     * Copies this with another value.
     *
     * @param orderId Id of the exchange. Give this or {@code client_order_id}.
     * @return the copy
     */
    public OrderOptions withOrderId(String orderId) {
        return new OrderOptions(orderId, clientOrderId);
    }

    /**
     * Copies this with another value.
     *
     * @param clientOrderId Your id of the order.
     * @return the copy
     */
    public OrderOptions withClientOrderId(String clientOrderId) {
        return new OrderOptions(orderId, clientOrderId);
    }
}
