// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/**
 * An order changed.
 *
 * @param order The order.
 */
public record AccountOrderEvent(Order order) implements AccountEvent {}
