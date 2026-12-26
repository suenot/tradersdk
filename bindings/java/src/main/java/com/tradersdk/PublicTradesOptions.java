// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/**
 * What can be left out. What you do not set is null.
 *
 * @param limit Most trades to return. Default: 100.
 */
public record PublicTradesOptions(Integer limit) {
    /** Sets only what must be given. */
    public PublicTradesOptions() {
        this(null);
    }

    /**
     * Copies this with another value.
     *
     * @param limit Most trades to return. Default: 100.
     * @return the copy
     */
    public PublicTradesOptions withLimit(int limit) {
        return new PublicTradesOptions(limit);
    }
}
