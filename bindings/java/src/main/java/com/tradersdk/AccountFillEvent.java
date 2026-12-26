// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/**
 * An order was executed, in part or in full.
 *
 * @param fill The execution.
 */
public record AccountFillEvent(Fill fill) implements AccountEvent {}
