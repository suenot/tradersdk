// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/**
 * What can be left out. What you do not set is null.
 *
 * @param sinceUs Start of the first candle. Without it the last ones are returned.
 * @param limit Most candles to return. Default: 100.
 */
public record CandlesOptions(Long sinceUs, Integer limit) {
    /** Sets only what must be given. */
    public CandlesOptions() {
        this(null, null);
    }

    /**
     * Copies this with another value.
     *
     * @param sinceUs Start of the first candle. Without it the last ones are returned.
     * @return the copy
     */
    public CandlesOptions withSinceUs(long sinceUs) {
        return new CandlesOptions(sinceUs, limit);
    }

    /**
     * Copies this with another value.
     *
     * @param limit Most candles to return. Default: 100.
     * @return the copy
     */
    public CandlesOptions withLimit(int limit) {
        return new CandlesOptions(sinceUs, limit);
    }
}
