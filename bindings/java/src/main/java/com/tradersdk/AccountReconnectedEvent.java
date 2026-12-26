// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/**
 * The connection was lost and is back. Events in between are gone: read open orders and positions
 * again.
 */
public record AccountReconnectedEvent() implements AccountEvent {}
