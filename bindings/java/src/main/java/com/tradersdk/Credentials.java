// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/**
 * API key of an account.
 *
 * @param key API key.
 * @param secret Secret of the key.
 * @param passphrase Passphrase, on exchanges that have one.
 */
public record Credentials(String key, String secret, String passphrase) {
    /**
     * Sets only what must be given.
     *
     * @param key API key.
     * @param secret Secret of the key.
     */
    public Credentials(String key, String secret) {
        this(key, secret, null);
    }

    /**
     * Copies this with another value.
     *
     * @param passphrase Passphrase, on exchanges that have one.
     * @return the copy
     */
    public Credentials withPassphrase(String passphrase) {
        return new Credentials(key, secret, passphrase);
    }

    /** Shows no secret. */
    @Override
    public String toString() {
        return "Credentials(hidden)";
    }
}
