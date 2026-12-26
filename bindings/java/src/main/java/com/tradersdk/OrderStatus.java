// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/** Order status. */
public enum OrderStatus implements Word {
    /** Order is pending (submitted but not yet accepted by exchange). */
    PENDING("pending"),

    /** Order is created but not yet filled. */
    NEW("new"),

    /** Order is partially filled. */
    PARTIALLY_FILLED("partially_filled"),

    /** Order is fully filled. */
    FILLED("filled"),

    /** Order was cancelled. */
    CANCELLED("cancelled"),

    /** Order was rejected. */
    REJECTED("rejected"),

    /** Order expired. */
    EXPIRED("expired"),

    /**
     * The exchange sent a status this version does not know. The order may still be open: ask the
     * exchange before acting on it.
     */
    UNKNOWN("unknown");

    private final String text;

    OrderStatus(String text) {
        this.text = text;
    }

    /** The word of the API. */
    @Override
    public String text() {
        return text;
    }
}
