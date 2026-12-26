// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/** Whether an account holds one position per instrument or two. */
public enum PositionMode implements Word {
    /** One position: a sell reduces a long. */
    ONE_WAY("one_way"),

    /** A long and a short side by side. */
    HEDGE("hedge");

    private final String text;

    PositionMode(String text) {
        this.text = text;
    }

    /** The word of the API. */
    @Override
    public String text() {
        return text;
    }
}
