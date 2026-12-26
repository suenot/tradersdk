// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/** Whether a book message replaces the book or patches it. */
public enum BookUpdateKind implements Word {
    /** Full replacement of the local book (initial sync or venue resend). */
    SNAPSHOT("snapshot"),

    /** Incremental change. A level with {@code quantity == 0.0} is removed. */
    DELTA("delta");

    private final String text;

    BookUpdateKind(String text) {
        this.text = text;
    }

    /** The word of the API. */
    @Override
    public String text() {
        return text;
    }
}
