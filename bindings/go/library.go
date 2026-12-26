package tradersdk

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/ebitengine/purego"
)

// Statuses of tradersdk.h.
const (
	statusOK        = 0
	statusError     = 1
	statusEnded     = 3
	statusCancelled = 4
)

// The functions of tradersdk.h that this package uses.
var library struct {
	open           func(config string, client *uint64, answer **byte) int32
	close          func(client uint64)
	startCall      func(client uint64, method, params string, done, context uintptr) uint64
	startSubscribe func(client uint64, stream, params string, done, context uintptr) uint64
	startNext      func(events uint64, done, context uintptr) uint64
	cancel         func(started uint64)
	closeEvents    func(events uint64)
	free           func(text *byte)
}

var loading struct {
	sync.Mutex
	loaded bool
}

// Load loads the shared library of tradersdk from a file. Without it, the first [Open]
// looks for the library in this order:
//
//   - the file that the environment variable TRADERSDK_LIBRARY names,
//   - the directory of the running program,
//   - the directories where the system looks for libraries.
//
// The library must have the [Version] of this package. It is loaded once: a later call
// does nothing.
func Load(path string) error {
	return load(func() (uintptr, error) { return openLibrary(path) })
}

func load(open func() (uintptr, error)) error {
	loading.Lock()
	defer loading.Unlock()
	if loading.loaded {
		return nil
	}
	handle, err := open()
	if err != nil {
		return fmt.Errorf("tradersdk: load the library: %w", err)
	}
	if err := bind(handle); err != nil {
		return fmt.Errorf("tradersdk: %w", err)
	}
	loading.loaded = true
	return nil
}

func find() (uintptr, error) {
	if path := os.Getenv("TRADERSDK_LIBRARY"); path != "" {
		return openLibrary(path)
	}
	name := "libtradersdk.so"
	switch runtime.GOOS {
	case "darwin":
		name = "libtradersdk.dylib"
	case "windows":
		name = "tradersdk.dll"
	}
	if program, err := os.Executable(); err == nil {
		path := filepath.Join(filepath.Dir(program), name)
		if _, err := os.Stat(path); !errors.Is(err, fs.ErrNotExist) {
			return openLibrary(path)
		}
	}
	return openLibrary(name)
}

func bind(handle uintptr) (err error) {
	// This is how purego says that a function is missing.
	defer func() {
		if missing := recover(); missing != nil {
			err = fmt.Errorf("this is not the library of tradersdk: %v", missing)
		}
	}()
	var version func() string
	purego.RegisterLibFunc(&version, handle, "tradersdk_version")
	if found := version(); found != Version {
		return fmt.Errorf("the library has version %s, and this package needs %s", found, Version)
	}
	purego.RegisterLibFunc(&library.open, handle, "tradersdk_open")
	purego.RegisterLibFunc(&library.close, handle, "tradersdk_close")
	purego.RegisterLibFunc(&library.startCall, handle, "tradersdk_start_call")
	purego.RegisterLibFunc(&library.startSubscribe, handle, "tradersdk_start_subscribe")
	purego.RegisterLibFunc(&library.startNext, handle, "tradersdk_start_next")
	purego.RegisterLibFunc(&library.cancel, handle, "tradersdk_cancel")
	purego.RegisterLibFunc(&library.closeEvents, handle, "tradersdk_close_events")
	purego.RegisterLibFunc(&library.free, handle, "tradersdk_free")
	return nil
}

// result is what a call ended with. The text is JSON.
type result struct {
	status int32
	text   []byte
}

// waiting has a channel for every call under way. C cannot keep a pointer of Go, so it
// gets the number.
var waiting struct {
	calls sync.Map
	last  atomic.Uintptr
}

// done is the one tradersdk_done of this package. It runs on a thread of the library.
var done = sync.OnceValue(func() uintptr {
	return purego.NewCallback(func(context uintptr, status int32, text *byte) {
		if call, found := waiting.calls.LoadAndDelete(context); found {
			call.(chan result) <- result{status, copied(text)}
		}
	})
})

// start starts a call with a function of the library. The channel gets its result.
func start(function func(done, context uintptr) uint64) (uint64, <-chan result) {
	// The thread of the library must never wait for a reader.
	call := make(chan result, 1)
	number := waiting.last.Add(1)
	waiting.calls.Store(number, call)
	return function(done(), number), call
}

// copied copies a text of C.
func copied(text *byte) []byte {
	if text == nil {
		return nil
	}
	length := 0
	for *(*byte)(unsafe.Add(unsafe.Pointer(text), length)) != 0 {
		length++
	}
	return append([]byte(nil), unsafe.Slice(text, length)...)
}
