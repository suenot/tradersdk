// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/**
 * Part of the book is lost. Drop your copy: the next book event of the symbol is a snapshot.
 *
 * @param symbol Unified symbol.
 */
public record MarketGapEvent(String symbol) implements MarketEvent {}
