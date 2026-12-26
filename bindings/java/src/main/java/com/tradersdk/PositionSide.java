// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/** Position side. */
public enum PositionSide implements Word {
    LONG("long"),
    SHORT("short");

    private final String text;

    PositionSide(String text) {
        this.text = text;
    }

    /** The word of the API. */
    @Override
    public String text() {
        return text;
    }
}
