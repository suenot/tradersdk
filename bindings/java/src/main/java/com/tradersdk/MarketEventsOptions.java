// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/**
 * What can be left out. What you do not set is null.
 *
 * @param trades Send trades. Default: true.
 * @param book Send the order book: a snapshot, then changes. Default: true.
 * @param bookDepth Levels of the book. The nearest depth the exchange has is taken.
 * @param buffer Events that wait for a slow reader. Default: 1024.
 */
public record MarketEventsOptions(
        Boolean trades,
        Boolean book,
        Integer bookDepth,
        Integer buffer) {
    /** Sets only what must be given. */
    public MarketEventsOptions() {
        this(null, null, null, null);
    }

    /**
     * Copies this with another value.
     *
     * @param trades Send trades. Default: true.
     * @return the copy
     */
    public MarketEventsOptions withTrades(boolean trades) {
        return new MarketEventsOptions(trades, book, bookDepth, buffer);
    }

    /**
     * Copies this with another value.
     *
     * @param book Send the order book: a snapshot, then changes. Default: true.
     * @return the copy
     */
    public MarketEventsOptions withBook(boolean book) {
        return new MarketEventsOptions(trades, book, bookDepth, buffer);
    }

    /**
     * Copies this with another value.
     *
     * @param bookDepth Levels of the book. The nearest depth the exchange has is taken.
     * @return the copy
     */
    public MarketEventsOptions withBookDepth(int bookDepth) {
        return new MarketEventsOptions(trades, book, bookDepth, buffer);
    }

    /**
     * Copies this with another value.
     *
     * @param buffer Events that wait for a slow reader. Default: 1024.
     * @return the copy
     */
    public MarketEventsOptions withBuffer(int buffer) {
        return new MarketEventsOptions(trades, book, bookDepth, buffer);
    }
}
