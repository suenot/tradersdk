// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

import java.util.List;

/**
 * The order book, whole or changed. A level with the size 0 is gone.
 *
 * @param symbol Unified symbol.
 * @param kind {@code snapshot} replaces the book, {@code delta} changes it.
 * @param bids Bids. The size is the new one, not a difference.
 * @param asks Asks. The size is the new one, not a difference.
 * @param firstSequence Number of the first change in this message. Can be null.
 * @param lastSequence Number of the last change in this message. Can be null.
 * @param previousSequence Number of the message before this one. Can be null.
 * @param tsUs Time of the exchange.
 * @param receivedUs Time the message arrived.
 */
public record MarketBookEvent(
        String symbol,
        BookUpdateKind kind,
        List<BookLevel> bids,
        List<BookLevel> asks,
        Long firstSequence,
        Long lastSequence,
        Long previousSequence,
        long tsUs,
        long receivedUs) implements MarketEvent {}
