// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/** Time in force for orders. */
public enum TimeInForce implements Word {
    /** Good Till Cancelled. */
    GTC("gtc"),

    /** Immediate Or Cancel. */
    IOC("ioc"),

    /** Fill Or Kill. */
    FOK("fok"),

    /** Post Only (maker only). */
    POST_ONLY("post_only"),

    /** Good Till Crossing (post-only on some exchanges). */
    GTX("gtx");

    private final String text;

    TimeInForce(String text) {
        this.text = text;
    }

    /** The word of the API. */
    @Override
    public String text() {
        return text;
    }
}
