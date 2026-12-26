// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/** Which prices an instrument accepts. */
public sealed interface PriceRule permits
        PriceTickRule,
        PriceSignificantDigitsRule,
        PriceBandsRule {}
