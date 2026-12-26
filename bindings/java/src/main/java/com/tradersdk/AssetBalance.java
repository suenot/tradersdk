// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

import java.math.BigDecimal;

/**
 * One coin of an account.
 *
 * @param asset Coin.
 * @param total Everything the account owns of it.
 * @param available What a new order can use.
 */
public record AssetBalance(String asset, BigDecimal total, BigDecimal available) {}
