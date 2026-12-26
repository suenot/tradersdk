// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/** Name of an exchange. */
public enum ExchangeName implements Word {
    BINANCE("binance"),
    BINGX("bingx"),
    BITFINEX("bitfinex"),
    BITFLYER("bitflyer"),
    BITGET("bitget"),
    BITHUMB("bithumb"),
    BYBIT("bybit"),
    CRYPTOCOM("cryptocom"),
    DERIBIT("deribit"),
    GATE("gate"),
    GEMINI("gemini"),
    HTX("htx"),
    HYPERLIQUID("hyperliquid"),
    KRAKEN("kraken"),
    KUCOIN("kucoin"),
    LBANK("lbank"),
    MEXC("mexc"),
    OKX("okx"),
    OURBIT("ourbit"),
    PHEMEX("phemex"),
    UPBIT("upbit"),
    WEEX("weex"),
    WHITEBIT("whitebit"),
    XT("xt");

    private final String text;

    ExchangeName(String text) {
        this.text = text;
    }

    /** The word of the API. */
    @Override
    public String text() {
        return text;
    }
}
