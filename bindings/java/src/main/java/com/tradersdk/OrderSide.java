// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/** Order side (buy/sell). */
public enum OrderSide implements Word {
    BUY("buy"),
    SELL("sell");

    private final String text;

    OrderSide(String text) {
        this.text = text;
    }

    /** The word of the API. */
    @Override
    public String text() {
        return text;
    }
}
