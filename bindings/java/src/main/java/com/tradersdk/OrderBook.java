// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

import java.util.List;

/**
 * Order book.
 *
 * @param symbol Unified symbol.
 * @param bids Bids, highest first.
 * @param asks Asks, lowest first.
 * @param sequence Update number of the exchange. Can be null.
 * @param tsUs Time of the snapshot. Can be null.
 */
public record OrderBook(
        String symbol,
        List<BookLevel> bids,
        List<BookLevel> asks,
        Long sequence,
        Long tsUs) {}
