package tradersdk

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"sync"
)

// Exchange is one market of one exchange. Any number of goroutines can use it at once.
type Exchange struct {
	info   ExchangeInfo
	client uint64
}

func open(config any) (*Exchange, error) {
	if err := load(find); err != nil {
		return nil, err
	}
	params, err := json.Marshal(config)
	if err != nil {
		return nil, fmt.Errorf("tradersdk: %w", err)
	}
	exchange := new(Exchange)
	var text *byte
	status := library.open(string(params), &exchange.client, &text)
	answer := result{status, copied(text)}
	library.free(text)
	if exchange.info, err = decoded[ExchangeInfo](answer); err != nil {
		return nil, err
	}
	return exchange, nil
}

// Info says what this exchange can do.
func (e *Exchange) Info() ExchangeInfo {
	return e.info
}

// Close closes the connections. A call under way still gets its answer, and open streams
// stay open until they are closed.
func (e *Exchange) Close() {
	library.close(e.client)
}

// Error describes the error with its kind and the code of the exchange.
func (e *Error) Error() string {
	code := ""
	if e.Code != "" {
		code = " (" + e.Code + ")"
	}
	return fmt.Sprintf("%s: %s%s: %s", e.Exchange, e.Kind, code, e.Message)
}

func decoded[T any](answer result) (T, error) {
	var value T
	if answer.status != statusOK {
		failure := new(Error)
		if err := json.Unmarshal(answer.text, failure); err != nil {
			return value, fmt.Errorf("tradersdk: status %d: %w", answer.status, err)
		}
		return value, failure
	}
	if err := json.Unmarshal(answer.text, &value); err != nil {
		return value, fmt.Errorf("tradersdk: read the answer: %w", err)
	}
	return value, nil
}

// read makes a call that changes nothing. It ends when the context does.
func read[T any](ctx context.Context, e *Exchange, method string, params any) (T, error) {
	return send[T](ctx, ctx.Done(), method, params, func(params string, done, context uintptr) uint64 {
		return library.startCall(e.client, method, params, done, context)
	})
}

// write makes a call that changes something. A cancelled context does not end it: nobody
// would know whether it went through.
func write[T any](ctx context.Context, e *Exchange, method string, params any) (T, error) {
	return send[T](ctx, nil, method, params, func(params string, done, context uintptr) uint64 {
		return library.startCall(e.client, method, params, done, context)
	})
}

func send[T any](
	ctx context.Context,
	cancelled <-chan struct{},
	name string,
	params any,
	function func(params string, done, context uintptr) uint64,
) (T, error) {
	var none T
	if err := ctx.Err(); err != nil {
		return none, err
	}
	text, err := json.Marshal(params)
	if err != nil {
		return none, fmt.Errorf("tradersdk: %s: %w", name, err)
	}
	started, call := start(func(done, context uintptr) uint64 {
		return function(string(text), done, context)
	})
	var answer result
	select {
	case answer = <-call:
	case <-cancelled:
		// It is done at once, with the answer if that came first.
		library.cancel(started)
		answer = <-call
	}
	if answer.status == statusCancelled {
		return none, ctx.Err()
	}
	return decoded[T](answer)
}

// Stream has events as they happen.
type Stream[T any] struct {
	events  chan T
	number  uint64
	closing chan struct{}
	once    sync.Once
	mutex   sync.Mutex
	err     error
}

func subscribe[T any](ctx context.Context, e *Exchange, name string, params any) (*Stream[T], error) {
	answer, err := send[json.Number](ctx, ctx.Done(), name, params, func(params string, done, context uintptr) uint64 {
		return library.startSubscribe(e.client, name, params, done, context)
	})
	if err != nil {
		return nil, err
	}
	number, err := strconv.ParseUint(answer.String(), 10, 64)
	if err != nil {
		return nil, fmt.Errorf("tradersdk: number of the stream: %w", err)
	}
	stream := &Stream[T]{
		events:  make(chan T),
		number:  number,
		closing: make(chan struct{}),
	}
	go stream.run()
	return stream, nil
}

func (s *Stream[T]) run() {
	defer close(s.events)
	defer library.closeEvents(s.number)
	for {
		_, call := start(func(done, context uintptr) uint64 {
			return library.startNext(s.number, done, context)
		})
		answer := <-call
		if answer.status == statusEnded {
			return
		}
		event, err := decoded[T](answer)
		if err != nil {
			s.mutex.Lock()
			s.err = err
			s.mutex.Unlock()
			return
		}
		select {
		case s.events <- event:
		case <-s.closing:
			return
		}
	}
}

// Events returns the channel of the events. It is closed when the stream has ended.
func (s *Stream[T]) Events() <-chan T {
	return s.events
}

// Err returns the error that ended the stream, or nil. Read it after the last event.
func (s *Stream[T]) Err() error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.err
}

// Close ends the stream. Nobody has to read the events that are left.
func (s *Stream[T]) Close() {
	s.once.Do(func() {
		close(s.closing)
		library.closeEvents(s.number)
	})
}
