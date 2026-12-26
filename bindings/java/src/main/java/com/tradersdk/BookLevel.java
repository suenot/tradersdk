// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

import java.math.BigDecimal;

/**
 * One price level of a book.
 *
 * @param price Price.
 * @param quantity Size at the price.
 */
public record BookLevel(BigDecimal price, BigDecimal quantity) {}
