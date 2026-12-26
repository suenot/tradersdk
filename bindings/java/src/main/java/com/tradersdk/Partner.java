// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/**
 * A broker, as the exchange has registered it.
 *
 * @param id Id of the partner.
 * @param name Name of the broker.
 * @param key Key of the broker, which signs the id. It is not the key of an account.
 */
public record Partner(String id, String name, String key) {
    /** Shows no secret. */
    @Override
    public String toString() {
        return "Partner(hidden)";
    }
}
