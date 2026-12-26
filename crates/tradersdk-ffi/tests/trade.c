/*
 * A C program on the mock exchange: it reads a ticker, places an order and sees
 * it arrive as an event. scripts/test_c.sh builds and runs it.
 */
#include "tradersdk.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static void check(const char *what, int32_t status, const char *text) {
    if (status != TRADERSDK_OK) {
        fprintf(stderr, "%s: status %d: %s\n", what, (int)status, text ? text : "");
        exit(1);
    }
    printf("%s: %.120s\n", what, text ? text : "ok");
}

static void contains(const char *text, const char *part) {
    if (text == NULL || strstr(text, part) == NULL) {
        fprintf(stderr, "no %s in %s\n", part, text ? text : "NULL");
        exit(1);
    }
}

int main(void) {
    const char *http_host = getenv("MOCK_HTTP_HOST");
    const char *ws_host = getenv("MOCK_WS_HOST");
    char config[512];
    uint64_t client = 0, events = 0;
    char *text = NULL;
    int32_t status;

    if (http_host == NULL || ws_host == NULL) {
        fprintf(stderr, "run this with scripts/test_c.sh\n");
        return 2;
    }
    printf("tradersdk %s\n", tradersdk_version());
    contains(tradersdk_exchanges(), "\"bybit\"");
    snprintf(config, sizeof config,
             "{\"name\": \"bybit\", \"market_type\": \"swap\","
             " \"credentials\": {\"key\": \"test-key\", \"secret\": \"test-secret\"},"
             " \"http_host\": \"%s\", \"ws_host\": \"%s\"}",
             http_host, ws_host);
    status = tradersdk_open(config, &client, &text);
    check("open", status, text);
    tradersdk_free(text);

    status = tradersdk_call(client, "ticker", "{\"symbol\": \"BTC/USDT:USDT\"}", &text);
    check("ticker", status, text);
    contains(text, "\"last\"");
    tradersdk_free(text);

    status = tradersdk_subscribe(client, "account_events", NULL, &events, &text);
    check("subscribe", status, text);
    status = tradersdk_call(client, "place_order",
                            "{\"order\": {\"symbol\": \"BTC/USDT:USDT\", \"side\": \"buy\","
                            " \"order_type\": \"market\", \"quantity\": \"0.001\","
                            " \"client_order_id\": \"from-c\"}}",
                            &text);
    check("place_order", status, text);
    contains(text, "\"order_id\"");
    tradersdk_free(text);
    status = tradersdk_next(events, 5000000, &text);
    check("event", status, text);
    contains(text, "from-c");
    tradersdk_free(text);

    status = tradersdk_call(client, "ticker", "{\"symbol\": \"NOPE/USDT:USDT\"}", &text);
    if (status != TRADERSDK_ERROR) {
        fprintf(stderr, "an unknown symbol gave status %d\n", (int)status);
        return 1;
    }
    contains(text, "\"symbol_not_found\"");
    tradersdk_free(text);

    tradersdk_close_events(events);
    tradersdk_close(client);
    puts("done");
    return 0;
}
