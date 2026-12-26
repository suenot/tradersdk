// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/** Market type for trading. */
public enum MarketType implements Word {
    SPOT("spot"),
    SWAP("swap");

    private final String text;

    MarketType(String text) {
        this.text = text;
    }

    /** The word of the API. */
    @Override
    public String text() {
        return text;
    }
}
