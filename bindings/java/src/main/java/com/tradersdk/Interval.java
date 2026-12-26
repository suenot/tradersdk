// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/**
 * Candlestick interval.
 *
 * <p>An exchange without candles of a length answers with the error {@code unsupported}.
 */
public enum Interval implements Word {
    M1("1m"),
    M3("3m"),
    M5("5m"),
    M15("15m"),
    M30("30m"),
    H1("1h"),
    H2("2h"),
    H4("4h"),
    H6("6h"),
    H12("12h"),
    D1("1d"),
    W1("1w");

    private final String text;

    Interval(String text) {
        this.text = text;
    }

    /** The word of the API. */
    @Override
    public String text() {
        return text;
    }
}
