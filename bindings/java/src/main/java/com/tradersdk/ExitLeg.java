// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/** What became of a take profit or a stop loss. */
public sealed interface ExitLeg permits
        ExitNotRequestedLeg,
        ExitAttachedLeg,
        ExitPlacedLeg,
        ExitFailedLeg {}
