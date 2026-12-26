/*
 * tradersdk: 24 crypto exchanges behind a dozen functions.
 *
 * Settings, parameters and answers are JSON in UTF-8. The file
 * bindings/contract.json of the repository describes them: every call, its
 * parameters and its answer.
 *
 * Clients and streams are numbers. A number is never used twice, so a function
 * that gets a closed one refuses it and does no harm. 0 is never a client or a
 * stream.
 *
 * Every function can be used from any thread. A function that returns a status
 * writes one text to its last parameter: the answer after TRADERSDK_OK, the
 * error after TRADERSDK_ERROR, and NULL otherwise. Free this text, and no other,
 * with tradersdk_free.
 */
#ifndef TRADERSDK_H
#define TRADERSDK_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* It worked. The text is the answer. */
#define TRADERSDK_OK 0
/* It did not work. The text is the error, see "error" of the contract. */
#define TRADERSDK_ERROR 1
/* tradersdk_next: there was no event in time. */
#define TRADERSDK_TIMEOUT 2
/* tradersdk_next: the stream has ended. It will send nothing more. */
#define TRADERSDK_ENDED 3
/* The call was stopped with tradersdk_cancel. */
#define TRADERSDK_CANCELLED 4

/*
 * Gets the result of a call that was started. It is called exactly once, on a
 * thread of the library. The text is valid until the function returns; it is
 * NULL unless the status is TRADERSDK_OK or TRADERSDK_ERROR.
 *
 * Return quickly, and use no function here that waits.
 *
 * Only when the system has no threads for the library, it is called by the
 * function that should have started the call, which then returns 0.
 */
typedef void (*tradersdk_done)(void *context, int32_t status, const char *text);

/* Version of the library, such as "0.14.0". Do not free it. */
const char *tradersdk_version(void);

/* Names of all exchanges as a JSON array. Do not free it. */
const char *tradersdk_exchanges(void);

/*
 * Set up one market of one exchange. It connects to nothing yet.
 *
 * config: "config" of the contract, such as
 *         {"name": "bybit", "market_type": "swap"}.
 * client: gets the number of the client, or 0.
 * answer: gets "info" of the contract, what the exchange can do.
 *
 * With NULL for client nothing stays open. That checks the settings.
 */
int32_t tradersdk_open(const char *config, uint64_t *client, char **answer);

/*
 * Close the client and its connections. Later calls are refused, a call that was
 * made or started before still gets its answer, open streams stay open.
 */
void tradersdk_close(uint64_t client);

/*
 * Make a call and wait for its answer.
 *
 * params: the parameters as JSON, or NULL for none.
 */
int32_t tradersdk_call(uint64_t client, const char *method, const char *params,
                       char **answer);

/*
 * Open a stream.
 *
 * stream: "account_events" waits until the exchange has accepted it.
 *         "market_events" checks the symbols and connects after this returns;
 *         when it cannot connect it tries again until the stream is closed.
 * events: gets the number of the stream, or 0.
 * error:  gets the error. It is NULL after TRADERSDK_OK.
 */
int32_t tradersdk_subscribe(uint64_t client, const char *stream,
                            const char *params, uint64_t *events, char **error);

/*
 * Wait for the next event of a stream.
 *
 * timeout_us: longest wait in microseconds; 0 does not wait, a negative number
 *             waits without end.
 */
int32_t tradersdk_next(uint64_t events, int64_t timeout_us, char **event);

/* Close a stream. A wait for its next event ends with TRADERSDK_ENDED. */
void tradersdk_close_events(uint64_t events);

/*
 * The same without waiting: `done` gets the result. Returns a number for
 * tradersdk_cancel.
 */
uint64_t tradersdk_start_call(uint64_t client, const char *method,
                              const char *params, tradersdk_done done,
                              void *context);

/* The text after TRADERSDK_OK is the number of the stream. */
uint64_t tradersdk_start_subscribe(uint64_t client, const char *stream,
                                   const char *params, tradersdk_done done,
                                   void *context);

/* The text after TRADERSDK_OK is the event. */
uint64_t tradersdk_start_next(uint64_t events, tradersdk_done done,
                              void *context);

/*
 * Stop a call that was started. `done` gets TRADERSDK_CANCELLED.
 *
 * A call that changes something, such as an order, cannot be stopped: nobody
 * would know whether it went through. It runs on and `done` gets its result.
 */
void tradersdk_cancel(uint64_t started);

/* Free a text that a function wrote. NULL is allowed. */
void tradersdk_free(char *text);

#ifdef __cplusplus
}
#endif

#endif
