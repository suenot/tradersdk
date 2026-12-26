// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/** An event of a market. */
public sealed interface MarketEvent permits
        MarketTradeEvent,
        MarketBookEvent,
        MarketGapEvent,
        MarketReconnectedEvent {}
