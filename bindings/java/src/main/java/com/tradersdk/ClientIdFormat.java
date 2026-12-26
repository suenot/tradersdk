// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/** Shape of your id of an order. */
public enum ClientIdFormat implements Word {
    /** Letters and digits. */
    ALPHANUMERIC("alphanumeric"),

    /** Letters, digits, {@code -} and {@code _}. */
    DASHED("dashed"),

    /** Digits, a positive number that fits 63 bits. */
    DIGITS("digits"),

    /** A UUID with dashes. */
    UUID("uuid"),

    /** {@code 0x} and 32 hexadecimal digits. */
    HEX128("hex128");

    private final String text;

    ClientIdFormat(String text) {
        this.text = text;
    }

    /** The word of the API. */
    @Override
    public String text() {
        return text;
    }
}
