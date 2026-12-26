// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/**
 * What can be left out. What you do not set is null.
 *
 * @param sinceUs The first entries from this time on. Without it the newest ones.
 * @param limit Most entries to return. Default: 100.
 */
public record OpenInterestHistoryOptions(Long sinceUs, Integer limit) {
    /** Sets only what must be given. */
    public OpenInterestHistoryOptions() {
        this(null, null);
    }

    /**
     * Copies this with another value.
     *
     * @param sinceUs The first entries from this time on. Without it the newest ones.
     * @return the copy
     */
    public OpenInterestHistoryOptions withSinceUs(long sinceUs) {
        return new OpenInterestHistoryOptions(sinceUs, limit);
    }

    /**
     * Copies this with another value.
     *
     * @param limit Most entries to return. Default: 100.
     * @return the copy
     */
    public OpenInterestHistoryOptions withLimit(int limit) {
        return new OpenInterestHistoryOptions(sinceUs, limit);
    }
}
