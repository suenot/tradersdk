// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/**
 * The connection was lost and is back. Trades in between may be missing.
 *
 * @param receivedUs Time of the new connection.
 */
public record MarketReconnectedEvent(long receivedUs) implements MarketEvent {}
