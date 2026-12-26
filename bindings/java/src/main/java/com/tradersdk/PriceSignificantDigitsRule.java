// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/**
 * A number of significant digits. Whole numbers are always accepted.
 *
 * @param digits Significant digits.
 * @param maxDecimals Most digits after the point.
 */
public record PriceSignificantDigitsRule(int digits, int maxDecimals) implements PriceRule {}
