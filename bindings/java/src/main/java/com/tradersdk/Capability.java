// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/** A call an adapter may support. */
public enum Capability implements Word {
    SERVER_TIME("server_time"),
    TICKER("ticker"),
    ORDER_BOOK("order_book"),
    CANDLES("candles"),
    PUBLIC_TRADES("public_trades"),
    FUNDING_RATE("funding_rate"),
    FUNDING_HISTORY("funding_history"),
    OPEN_INTEREST("open_interest"),
    OPEN_INTEREST_HISTORY("open_interest_history"),
    BALANCES("balances"),
    POSITIONS("positions"),
    SET_LEVERAGE("set_leverage"),
    SET_MARGIN_MODE("set_margin_mode"),
    POSITION_MODE("position_mode"),
    CONNECT_ORDERS("connect_orders"),
    PLACE_ORDER("place_order"),
    EDIT_ORDER("edit_order"),
    CANCEL_ORDER("cancel_order"),
    CANCEL_ALL_ORDERS("cancel_all_orders"),
    GET_ORDER("get_order"),
    OPEN_ORDERS("open_orders"),
    ORDER_HISTORY("order_history"),
    FILLS("fills"),
    ACCOUNT_EVENTS("account_events");

    private final String text;

    Capability(String text) {
        this.text = text;
    }

    /** The word of the API. */
    @Override
    public String text() {
        return text;
    }
}
