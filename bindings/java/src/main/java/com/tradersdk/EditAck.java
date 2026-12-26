// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/**
 * The ids of an order after it was changed.
 *
 * @param orderId Id of the exchange. It is a new one where the exchange replaces the order.
 * @param clientOrderId Id of the client, when the answer or the call named it. Can be null.
 * @param tsUs Time of the exchange. Can be null.
 */
public record EditAck(String orderId, String clientOrderId, Long tsUs) {}
