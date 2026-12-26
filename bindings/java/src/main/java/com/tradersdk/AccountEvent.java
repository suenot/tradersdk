// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/** An event of an account. */
public sealed interface AccountEvent permits
        AccountOrderEvent,
        AccountFillEvent,
        AccountReconnectedEvent,
        AccountUnreadableEvent,
        AccountClosedEvent {}
