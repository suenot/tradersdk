// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/** Aggressor (taker) side of a public trade. */
public enum TakerSide implements Word {
    BUY("buy"),
    SELL("sell"),
    UNKNOWN("unknown");

    private final String text;

    TakerSide(String text) {
        this.text = text;
    }

    /** The word of the API. */
    @Override
    public String text() {
        return text;
    }
}
