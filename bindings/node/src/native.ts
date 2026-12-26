import { existsSync } from "node:fs";
import { join } from "node:path";

/** crates/tradersdk-node: texts in, texts out. */
interface Native {
  readonly VERSION: string;
  exchanges(): string[];
  readonly Client: new (settings: string) => NativeClient;
}

export interface NativeClient {
  /** The ExchangeInfo as JSON. */
  readonly info: string;
  call(method: string, params: string): Promise<string>;
  subscribe(stream: string, params: string): Promise<NativeEvents>;
  close(): void;
}

export interface NativeEvents {
  /** The next event as JSON, or null when there is none now. */
  take(): string | null;
  /** Wait for the next event. False at the end. */
  ready(): Promise<boolean>;
  close(): void;
}

function load(): Native {
  const platform = `${process.platform}-${process.arch}`;
  const file = join(__dirname, "..", "native", `${platform}.node`);
  try {
    return require(file) as Native;
  } catch (cause) {
    const problem = existsSync(file)
      ? `cannot load its native module for ${platform}`
      : `has no native module for ${platform}`;
    throw new Error(`tradersdk ${problem}. See https://tradersdk.com/docs`, { cause });
  }
}

export const native = load();
