// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/** Which price sets off a trigger. */
public enum TriggerBy implements Word {
    /** Last trade. */
    LAST("last"),

    /** Mark price. */
    MARK("mark"),

    /** Index price. */
    INDEX("index");

    private final String text;

    TriggerBy(String text) {
        this.text = text;
    }

    /** The word of the API. */
    @Override
    public String text() {
        return text;
    }
}
