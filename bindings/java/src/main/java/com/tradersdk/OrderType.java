// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/** Order type. */
public enum OrderType implements Word {
    MARKET("market"),
    LIMIT("limit"),
    STOP_MARKET("stop_market"),
    STOP_LIMIT("stop_limit"),
    TAKE_PROFIT_MARKET("take_profit_market"),
    TAKE_PROFIT_LIMIT("take_profit_limit"),
    TRAILING_STOP("trailing_stop");

    private final String text;

    OrderType(String text) {
        this.text = text;
    }

    /** The word of the API. */
    @Override
    public String text() {
        return text;
    }
}
