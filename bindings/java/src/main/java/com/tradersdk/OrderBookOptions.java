// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/**
 * What can be left out. What you do not set is null.
 *
 * @param depth Levels on each side. Default: 50.
 */
public record OrderBookOptions(Integer depth) {
    /** Sets only what must be given. */
    public OrderBookOptions() {
        this(null);
    }

    /**
     * Copies this with another value.
     *
     * @param depth Levels on each side. Default: 50.
     * @return the copy
     */
    public OrderBookOptions withDepth(int depth) {
        return new OrderBookOptions(depth);
    }
}
