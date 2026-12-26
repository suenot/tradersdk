// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/**
 * What can be left out. What you do not set is null.
 *
 * @param symbol Only this symbol.
 */
public record CancelAllOrdersOptions(String symbol) {
    /** Sets only what must be given. */
    public CancelAllOrdersOptions() {
        this(null);
    }

    /**
     * Copies this with another value.
     *
     * @param symbol Only this symbol.
     * @return the copy
     */
    public CancelAllOrdersOptions withSymbol(String symbol) {
        return new CancelAllOrdersOptions(symbol);
    }
}
