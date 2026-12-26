// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

import java.math.BigDecimal;
import java.util.List;

/**
 * Money of an account.
 *
 * @param assets Coins with a balance.
 * @param equity Value of the account with open profit, when the exchange counts it. Can be
 *     null.
 * @param available Margin a new position can use, when the exchange counts it. Can be null.
 * @param currency Currency of {@code equity} and {@code available}. Can be null.
 */
public record Balances(
        List<AssetBalance> assets,
        BigDecimal equity,
        BigDecimal available,
        String currency) {}
