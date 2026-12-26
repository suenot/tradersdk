# tradersdk as a C library

One library file and one header give C, and every language that can load a C library, the
24 exchanges of [tradersdk](https://github.com/suenot/tradersdk).

```bash
curl -L https://github.com/suenot/tradersdk/releases/download/v0.13.0/tradersdk-c-0.13.0-linux-x64.tar.gz | tar -xz
cd tradersdk-c-0.13.0-linux-x64
cc -I include your_program.c -L lib -ltradersdk -Wl,-rpath,"$PWD/lib"
```

The archives of a [release](https://github.com/suenot/tradersdk/releases) are for
`linux-x64`, `linux-arm64` (glibc 2.28 or newer), `osx-arm64`, `osx-x64` (macOS 11 or
newer) and `win-x64`. To build the library yourself, with a static one beside it, run
`cargo build --release -p tradersdk-ffi`.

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

[tests/trade.c](https://github.com/suenot/tradersdk/blob/main/crates/tradersdk-ffi/tests/trade.c) is a whole program: it reads a price, places an order and
sees it filled on the stream of the account.

- **Calls** take their parameters as a JSON object and answer in JSON.
  [contract.json](https://github.com/suenot/tradersdk/blob/main/bindings/contract.json) lists every call and stream with its
  parameters, answers and types as JSON Schema.
- **Amounts** are text in answers, because a JSON number loses digits in most languages.
- **Errors** are JSON too: `kind` says what went wrong and `retryable` whether the same
  call can work again.
- **Two ways to wait:** `tradersdk_call` and `tradersdk_next` block, the functions with
  `start` in their name call you back from a thread of the library.
- **Streams** are read event by event with `tradersdk_next` or `tradersdk_start_next`.
- **Memory:** a text that a function writes to its last parameter is yours: give it back
  with `tradersdk_free`. The texts of `tradersdk_version` and `tradersdk_exchanges` and
  the one that a callback gets belong to the library. Copy what a callback should keep.
- **Closing a client** leaves the calls that were made before under way: each still gets
  its answer.
- **An order under way cannot be cancelled** with `tradersdk_cancel`: it still reaches the
  exchange, and you get its answer.

Python, JavaScript, Go, C# and Java have a
[ready package](https://github.com/suenot/tradersdk#other-languages).
