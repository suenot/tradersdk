// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/**
 * Unit in which an exchange takes the size of a spot market order. The library converts at the best
 * price.
 */
public enum MarketUnit implements Word {
    /** Base coins only. */
    BASE("base"),

    /** Quote currency only. */
    QUOTE("quote"),

    /** Both. */
    EITHER("either");

    private final String text;

    MarketUnit(String text) {
        this.text = text;
    }

    /** The word of the API. */
    @Override
    public String text() {
        return text;
    }
}
