package proxy

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log"
	"strings"
	"sync"
	"testing"
	"time"
)

// logBuffer is a concurrency-safe io.Writer that collects log output: the
// watch goroutine writes into it while the test reads it, so it must be
// guarded by a mutex (a plain bytes.Buffer is a data race)
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

// snapshot returns the log output written so far
func (l *logBuffer) snapshot() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// waitFor polls the buffer until it contains want or the deadline passes,
// returning the last snapshot
func (l *logBuffer) waitFor(want string, timeout time.Duration) string {
	deadline := time.Now().Add(timeout)
	for {
		if s := l.snapshot(); strings.Contains(s, want) {
			return s
		}
		if time.Now().After(deadline) {
			return l.snapshot()
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// captureLogs redirects the standard logger into a buffer for the test's duration
func captureLogs(t *testing.T) *logBuffer {
	t.Helper()
	buf := &logBuffer{}
	old := log.Writer()
	log.SetOutput(buf)
	t.Cleanup(func() {
		log.SetOutput(old)
		buf.mu.Lock()
		buf.buf.Reset()
		buf.mu.Unlock()
	})
	return buf
}

// blockedBody blocks every read until closed: it stands in for a backend still
// generating (the stream neither ends nor errors on its own). A closed
// mid-stream body reports an error, not io.EOF: a stream cut short is not a
// clean end
type blockedBody struct {
	release chan struct{}
	once    sync.Once
	done    chan struct{}
}

var errBlockedClosed = errors.New("backend body closed mid-stream")

func newBlockedBody() *blockedBody {
	return &blockedBody{release: make(chan struct{}), done: make(chan struct{})}
}

func (b *blockedBody) Read(p []byte) (int, error) {
	<-b.release
	return 0, errBlockedClosed
}

func (b *blockedBody) Close() error {
	b.once.Do(func() {
		close(b.release)
		close(b.done)
	})
	return nil
}

// a client close that races a COMPLETED stream (the backend EOF was already
// observed, e.g. go-openai stops at the final [DONE] and closes before the
// proxy unwinds) is a harmless early shutdown: watch must not report it as a
// mid-stream disconnect
func TestCtxBodyCompletedStreamCancelIsSilent(t *testing.T) {
	buf := captureLogs(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b := &ctxBody{ctx: ctx, rc: io.NopCloser(strings.NewReader("hello")), quit: make(chan struct{})}
	b.watch()
	// read the stream to its end: the backend EOF sets the done mark
	if _, err := io.ReadAll(b); err != nil {
		t.Fatalf("read: %v", err)
	}
	if !b.done.Load() {
		t.Fatal("the done mark must be set after the backend EOF")
	}
	cancel() // the client closes right after the last byte
	time.Sleep(100 * time.Millisecond)
	if got := buf.snapshot(); strings.Contains(got, "client disconnected") {
		t.Fatalf("a completed stream must not be logged as an abort: %q", got)
	}
}

// a buffered backend EOF must not be masked by a canceled ctx: a Read issued
// after the client went away still reports the completed stream (the content,
// then a clean io.EOF setting the done mark), so the watch goroutine can tell
// the early shutdown from a genuine mid-stream abort
func TestCtxBodyBufferedEOFNotMaskedByCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b := &ctxBody{ctx: ctx, rc: io.NopCloser(strings.NewReader("hello")), quit: make(chan struct{})}
	cancel() // the client goes away before the copy loop reads
	data, err := io.ReadAll(b)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(data) != "hello" {
		t.Fatalf("data = %q, want %q", data, "hello")
	}
	if !b.done.Load() {
		t.Fatal("the buffered EOF must set the done mark even after cancellation")
	}
}

// a client disconnect while the stream is still in flight (the backend is
// blocked generating) is a genuine abort: watch logs it and closes the body
func TestCtxBodyMidStreamCancelLogs(t *testing.T) {
	buf := captureLogs(t)
	rc := newBlockedBody()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b := &ctxBody{ctx: ctx, rc: rc, quit: make(chan struct{})}
	b.watch()
	go b.Read(make([]byte, 16)) // the copy loop is blocked on the backend read
	time.Sleep(50 * time.Millisecond)
	cancel() // the client disconnects mid-stream

	if got := buf.waitFor("client disconnected", 2*time.Second); !strings.Contains(got, "client disconnected") {
		t.Fatalf("a mid-stream disconnect must be logged: %q", got)
	}
	select {
	case <-rc.done:
	case <-time.After(2 * time.Second):
		t.Fatal("the mid-stream disconnect must close the backend body")
	}
}
