// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/**
 * What can be left out. What you do not set is null.
 *
 * @param symbol Only this symbol.
 */
public record PositionsOptions(String symbol) {
    /** Sets only what must be given. */
    public PositionsOptions() {
        this(null);
    }

    /**
     * Copies this with another value.
     *
     * @param symbol Only this symbol.
     * @return the copy
     */
    public PositionsOptions withSymbol(String symbol) {
        return new PositionsOptions(symbol);
    }
}
