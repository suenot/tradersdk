import { native } from "./native.js";
import type { ExchangeName } from "./types.js";

export * from "./calls.js";
export { ExchangeError, type Stream } from "./runtime.js";
export type * from "./types.js";

/** Version of the library. */
export const version: string = native.VERSION;

/** Names of the exchanges. */
export function exchanges(): ExchangeName[] {
  return native.exchanges() as ExchangeName[];
}
