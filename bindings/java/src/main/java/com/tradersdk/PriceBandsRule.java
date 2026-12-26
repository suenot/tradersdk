// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

import java.util.List;

/**
 * The tick depends on the price.
 *
 * @param bands Bands, from the lowest price up.
 */
public record PriceBandsRule(List<PriceBand> bands) implements PriceRule {}
