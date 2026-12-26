// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/**
 * What can be left out. What you do not set is null.
 *
 * @param credentials API key of an account. Public calls work without one.
 * @param testnet Use the test environment. An exchange without one is an error.
 * @param httpHost Scheme and host to use instead of the REST host of the exchange.
 * @param wsHost Scheme and host to use instead of the WebSocket host of the exchange.
 * @param partner Broker for whom the exchange counts the orders. Only KuCoin reads it.
 */
public record ExchangeOptions(
        Credentials credentials,
        Boolean testnet,
        String httpHost,
        String wsHost,
        Partner partner) {
    /** Sets only what must be given. */
    public ExchangeOptions() {
        this(null, null, null, null, null);
    }

    /**
     * Copies this with another value.
     *
     * @param credentials API key of an account. Public calls work without one.
     * @return the copy
     */
    public ExchangeOptions withCredentials(Credentials credentials) {
        return new ExchangeOptions(credentials, testnet, httpHost, wsHost, partner);
    }

    /**
     * Copies this with another value.
     *
     * @param testnet Use the test environment. An exchange without one is an error.
     * @return the copy
     */
    public ExchangeOptions withTestnet(boolean testnet) {
        return new ExchangeOptions(credentials, testnet, httpHost, wsHost, partner);
    }

    /**
     * Copies this with another value.
     *
     * @param httpHost Scheme and host to use instead of the REST host of the exchange.
     * @return the copy
     */
    public ExchangeOptions withHttpHost(String httpHost) {
        return new ExchangeOptions(credentials, testnet, httpHost, wsHost, partner);
    }

    /**
     * Copies this with another value.
     *
     * @param wsHost Scheme and host to use instead of the WebSocket host of the exchange.
     * @return the copy
     */
    public ExchangeOptions withWsHost(String wsHost) {
        return new ExchangeOptions(credentials, testnet, httpHost, wsHost, partner);
    }

    /**
     * Copies this with another value.
     *
     * @param partner Broker for whom the exchange counts the orders. Only KuCoin reads it.
     * @return the copy
     */
    public ExchangeOptions withPartner(Partner partner) {
        return new ExchangeOptions(credentials, testnet, httpHost, wsHost, partner);
    }
}
