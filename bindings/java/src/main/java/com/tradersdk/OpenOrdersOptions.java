// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/**
 * What can be left out. What you do not set is null.
 *
 * @param symbol Only this symbol.
 */
public record OpenOrdersOptions(String symbol) {
    /** Sets only what must be given. */
    public OpenOrdersOptions() {
        this(null);
    }

    /**
     * Copies this with another value.
     *
     * @param symbol Only this symbol.
     * @return the copy
     */
    public OpenOrdersOptions withSymbol(String symbol) {
        return new OpenOrdersOptions(symbol);
    }
}
