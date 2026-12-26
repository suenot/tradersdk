// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/** How the size and the profit of an instrument are counted. */
public enum InstrumentKind implements Word {
    /** Coins change hands. */
    SPOT("spot"),

    /** A perpetual settled in the quote currency. Sizes are in base coins. */
    LINEAR("linear"),

    /** A perpetual settled in the base coin. Sizes are in the quote currency. */
    INVERSE("inverse");

    private final String text;

    InstrumentKind(String text) {
        this.text = text;
    }

    /** The word of the API. */
    @Override
    public String text() {
        return text;
    }
}
