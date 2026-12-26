// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/**
 * The stream ended and will not come back. This is its last event.
 *
 * @param error Why.
 */
public record AccountClosedEvent(ErrorInfo error) implements AccountEvent {}
