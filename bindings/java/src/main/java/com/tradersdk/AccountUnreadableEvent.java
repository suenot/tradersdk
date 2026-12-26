// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/**
 * A message could not be read. The connection stays open.
 *
 * @param error Why.
 */
public record AccountUnreadableEvent(ErrorInfo error) implements AccountEvent {}
