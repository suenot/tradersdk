# tradersdk as a C library

One library file and one header give C, and every language that can load a C library, the
24 exchanges of [tradersdk](https://github.com/suenot/tradersdk).

```bash
cargo build --release -p tradersdk-ffi
# target/release/libtradersdk.so, .dylib or .dll, and the static library
# crates/tradersdk-ffi/include/tradersdk.h
```

```c
#include "tradersdk.h"

uint64_t client;
char *answer;
if (tradersdk_open("{\"name\":\"bybit\",\"market_type\":\"swap\"}", &client, &answer) == TRADERSDK_OK) {
    tradersdk_free(answer);
    if (tradersdk_call(client, "ticker", "{\"symbol\":\"BTC/USDT:USDT\"}", &answer) == TRADERSDK_OK) {
        puts(answer);
    }
    tradersdk_free(answer);
    tradersdk_close(client);
}
```

[tests/trade.c](tests/trade.c) is a whole program: it reads a price, places an order and
sees it filled on the stream of the account.

- **Calls** take their parameters as a JSON object and answer in JSON.
  [bindings/contract.json](../../bindings/contract.json) lists every call and stream with
  its parameters, answers and types as JSON Schema.
- **Amounts** are text in answers, because a JSON number loses digits in most languages.
- **Errors** are JSON too: `kind` says what went wrong and `retryable` whether the same
  call can work again.
- **Two ways to wait:** `tradersdk_call` and `tradersdk_next` block, the functions with
  `start` in their name call you back from a thread of the library.
- **Streams** are read event by event with `tradersdk_next` or `tradersdk_start_next`.
- **Memory:** give every text of the library back with `tradersdk_free`.
- **An order under way cannot be cancelled** with `tradersdk_cancel`: it still reaches the
  exchange, and you get its answer.

For Python there is a ready [package](../../bindings/python).
