/// <reference lib="esnext.disposable" preserve="true" />

import { native, type NativeClient, type NativeEvents } from "./native.js";
import type { ErrorInfo, ErrorKind, ExchangeInfo } from "./types.js";

/** An error of an exchange or of the library. `kind` says what to do about it. */
export class ExchangeError extends Error {
  /** What went wrong. */
  readonly kind: ErrorKind;
  /** Name of the exchange, or `tradersdk` when no exchange is part of it. */
  readonly exchange: string;
  /** Code of the exchange. */
  readonly code: string | null;
  /**
   * Your id of the order that the error is about. After `outcome_unknown` look the
   * order up by it before you send another one.
   */
  readonly client_order_id: string | null;
  /** How long to wait before the next request. */
  readonly retry_after_us: number | null;
  /** Whether the same call can work when it is repeated. */
  readonly retryable: boolean;

  constructor(info: ErrorInfo) {
    const code = info.code === null ? "" : ` (${info.code})`;
    super(`${info.exchange}: ${info.kind}${code}: ${info.message}`);
    this.kind = info.kind;
    this.exchange = info.exchange;
    this.code = info.code;
    this.client_order_id = info.client_order_id;
    this.retry_after_us = info.retry_after_us;
    this.retryable = info.retryable;
  }

  static {
    this.prototype.name = "ExchangeError";
  }
}

/** The native module puts the ErrorInfo as JSON into the message. */
function translated(error: unknown): unknown {
  if (error instanceof Error && error.message.startsWith("{")) {
    return new ExchangeError(JSON.parse(error.message) as ErrorInfo);
  }
  return error;
}

function text(params: object): string {
  return JSON.stringify(params, (name, value: unknown) => {
    // JSON has no such numbers, and null would mean that the value was left out.
    if (typeof value === "number" && !Number.isFinite(value)) {
      throw new TypeError(`${name} is ${value}`);
    }
    return value;
  });
}

/** What the generated calls need. */
export class Connection {
  /** What this exchange can do. */
  readonly info: ExchangeInfo;
  readonly #client: NativeClient;

  protected constructor(settings: object) {
    const json = text(settings);
    try {
      this.#client = new native.Client(json);
    } catch (error) {
      throw translated(error);
    }
    this.info = JSON.parse(this.#client.info) as ExchangeInfo;
  }

  /**
   * Close the connections. A call under way still gets its answer, and open streams
   * stay open until they are closed.
   */
  close(): void {
    this.#client.close();
  }

  [Symbol.dispose](): void {
    this.close();
  }

  protected async _call<T>(method: string, params: object): Promise<T> {
    try {
      return JSON.parse(await this.#client.call(method, text(params))) as T;
    } catch (error) {
      throw translated(error);
    }
  }

  protected async _stream<E>(stream: string, params: object): Promise<Stream<E>> {
    try {
      return new Stream<E>(await this.#client.subscribe(stream, text(params)));
    } catch (error) {
      throw translated(error);
    }
  }
}

/**
 * Events as they happen. Read them with `for await`; leaving the loop closes the
 * stream.
 */
export class Stream<E> implements AsyncIterableIterator<E, undefined> {
  readonly #events: NativeEvents;

  /** @internal */
  constructor(events: NativeEvents) {
    this.#events = events;
  }

  /** The next event. It waits when there is none, and is done when the stream is closed. */
  async next(): Promise<IteratorResult<E, undefined>> {
    do {
      const event = this.#events.take();
      if (event !== null) {
        return { done: false, value: JSON.parse(event) as E };
      }
    } while (await this.#events.ready());
    return { done: true, value: undefined };
  }

  async return(): Promise<IteratorResult<E, undefined>> {
    this.close();
    return { done: true, value: undefined };
  }

  /** End the stream. A reader that waits for an event is done. */
  close(): void {
    this.#events.close();
  }

  [Symbol.asyncIterator](): this {
    return this;
  }

  [Symbol.dispose](): void {
    this.close();
  }
}
