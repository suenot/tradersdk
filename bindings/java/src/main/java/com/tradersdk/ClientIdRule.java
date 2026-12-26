// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/**
 * What your id of an order may look like.
 *
 * @param format Shape of the id.
 * @param maxLen Longest id, with the prefix.
 * @param prefix Text every id starts with. It is added when it is missing.
 */
public record ClientIdRule(ClientIdFormat format, int maxLen, String prefix) {}
