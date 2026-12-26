// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/** Margin mode. */
public enum MarginMode implements Word {
    CROSS("cross"),
    ISOLATED("isolated");

    private final String text;

    MarginMode(String text) {
        this.text = text;
    }

    /** The word of the API. */
    @Override
    public String text() {
        return text;
    }
}
