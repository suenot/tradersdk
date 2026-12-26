// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/**
 * What can be left out. What you do not set is null.
 *
 * @param symbol Only this symbol. Some exchanges need one.
 * @param sinceUs The first entries from this time on. Without it the newest ones.
 * @param limit Most entries to return. Default: 100.
 */
public record FillsOptions(String symbol, Long sinceUs, Integer limit) {
    /** Sets only what must be given. */
    public FillsOptions() {
        this(null, null, null);
    }

    /**
     * Copies this with another value.
     *
     * @param symbol Only this symbol. Some exchanges need one.
     * @return the copy
     */
    public FillsOptions withSymbol(String symbol) {
        return new FillsOptions(symbol, sinceUs, limit);
    }

    /**
     * Copies this with another value.
     *
     * @param sinceUs The first entries from this time on. Without it the newest ones.
     * @return the copy
     */
    public FillsOptions withSinceUs(long sinceUs) {
        return new FillsOptions(symbol, sinceUs, limit);
    }

    /**
     * Copies this with another value.
     *
     * @param limit Most entries to return. Default: 100.
     * @return the copy
     */
    public FillsOptions withLimit(int limit) {
        return new FillsOptions(symbol, sinceUs, limit);
    }
}
