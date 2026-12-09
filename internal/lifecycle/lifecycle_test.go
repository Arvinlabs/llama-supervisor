package lifecycle

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

// hookLog records the hook calls in order (the hooks run outside the tracker
// lock, so concurrent marks keep a consistent order)
type hookLog struct {
	mu      sync.Mutex
	entries []string
}

func (h *hookLog) add(s string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.entries = append(h.entries, s)
}

func (h *hookLog) snapshot() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.entries...)
}

// healthServer serves /health with the given status (any other path 404s)
func healthServer(t *testing.T, status int) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(status)
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// MarkDown opens the window: OnDown fires with the source and Restarting is true
func TestMarkDownOpensWindow(t *testing.T) {
	log := &hookLog{}
	tr := New(context.Background(), "", time.Second, Hooks{
		OnDown: func(source string) { log.add("down:" + source) },
	})
	tr.MarkDown("watchdog")
	if !tr.Restarting() {
		t.Fatal("the window must be open right after a mark")
	}
	if tr.Source() != "watchdog" {
		t.Fatalf("source = %q, want %q", tr.Source(), "watchdog")
	}
	if got := log.snapshot(); len(got) != 1 || got[0] != "down:watchdog" {
		t.Fatalf("hooks = %v, want exactly one down:watchdog", got)
	}
}

// WaitForReady on a ready backend: the ready hooks run before the window
// closes, and the settled hook fires with ready=true exactly once
func TestWaitForReadySettlesUp(t *testing.T) {
	srv := healthServer(t, http.StatusOK)
	log := &hookLog{}
	tr := New(context.Background(), srv.URL, time.Second, Hooks{
		OnDown:    func(source string) { log.add("down:" + source) },
		OnSettled: func(ready bool) { log.add(fmt.Sprint("settled:", ready)) },
	})
	tr.OnReady(func() { log.add("ready") })
	tr.MarkDown("restart")
	tr.WaitForReady("restart")
	if tr.Restarting() {
		t.Fatal("the window must be closed after a successful readiness wait")
	}
	want := []string{"down:restart", "ready", "settled:true"}
	got := log.snapshot()
	if len(got) != len(want) {
		t.Fatalf("hooks = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("hooks = %v, want %v", got, want)
		}
	}
}

// WaitForReady that never sees a ready backend gives up after the bound: the
// settled hook fires with ready=false and the window closes (the health poller
// settles the state from the port)
func TestWaitForReadyGivesUp(t *testing.T) {
	srv := healthServer(t, http.StatusServiceUnavailable)
	log := &hookLog{}
	tr := New(context.Background(), srv.URL, 200*time.Millisecond, Hooks{
		OnSettled: func(ready bool) { log.add(fmt.Sprint("settled:", ready)) },
	})
	tr.MarkDown("probe")
	start := time.Now()
	tr.WaitForReady("probe")
	if elapsed := time.Since(start); elapsed < 150*time.Millisecond {
		t.Fatalf("WaitForReady returned after %s, it must have waited for the bound", elapsed)
	}
	if tr.Restarting() {
		t.Fatal("the window must be closed after the wait gave up")
	}
	if got := log.snapshot(); len(got) != 1 || got[0] != "settled:false" {
		t.Fatalf("hooks = %v, want exactly one settled:false", got)
	}
}

// Settle closes the window without a probe (the settled hook fires with
// ready=false) and is a no-op when no window is open
func TestSettleClosesWindow(t *testing.T) {
	log := &hookLog{}
	tr := New(context.Background(), "", time.Second, Hooks{
		OnSettled: func(ready bool) { log.add(fmt.Sprint("settled:", ready)) },
	})
	tr.Settle() // no window: no hook, no panic
	if got := log.snapshot(); len(got) != 0 {
		t.Fatalf("hooks = %v, want none", got)
	}
	tr.MarkDown("lazy-stop")
	tr.Settle()
	if tr.Restarting() {
		t.Fatal("Settle must close the window")
	}
	if got := log.snapshot(); len(got) != 1 || got[0] != "settled:false" {
		t.Fatalf("hooks = %v, want exactly one settled:false", got)
	}
}

// a newer mark supersedes an in-flight readiness wait: the superseded wait
// returns without settling, and the new window stays open
func TestNewerMarkSupersedesWait(t *testing.T) {
	srv := healthServer(t, http.StatusServiceUnavailable)
	log := &hookLog{}
	tr := New(context.Background(), srv.URL, 300*time.Millisecond, Hooks{
		OnSettled: func(ready bool) { log.add(fmt.Sprint("settled:", ready)) },
	})
	tr.MarkDown("lazy-start")
	go tr.WaitForReady("lazy-start")
	time.Sleep(50 * time.Millisecond)  // let the first wait get into its probe loop
	tr.MarkDown("lazy-start")          // a retry: the in-flight wait is now stale
	time.Sleep(500 * time.Millisecond) // well past the first wait's bound
	if !tr.Restarting() {
		t.Fatal("the new window must stay open")
	}
	if got := log.snapshot(); len(got) != 0 {
		t.Fatalf("hooks = %v, want none (the superseded wait must not settle)", got)
	}
}

// SettleWhenReady returns immediately (the fire-and-forget policies must not
// block) and the background wait settles the window once the probe sees the
// backend ready
func TestSettleWhenReadyReturnsImmediately(t *testing.T) {
	srv := healthServer(t, http.StatusOK)
	log := &hookLog{}
	tr := New(context.Background(), srv.URL, time.Second, Hooks{
		OnSettled: func(ready bool) { log.add(fmt.Sprint("settled:", ready)) },
	})
	tr.MarkDown("restart")
	start := time.Now()
	tr.SettleWhenReady("restart")
	if elapsed := time.Since(start); elapsed > 50*time.Millisecond {
		t.Fatalf("SettleWhenReady blocked for %s, it must return immediately", elapsed)
	}
	deadline := time.Now().Add(3 * time.Second)
	for tr.Restarting() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if tr.Restarting() {
		t.Fatal("the background wait must settle the window")
	}
	if got := log.snapshot(); len(got) != 1 || got[0] != "settled:true" {
		t.Fatalf("hooks = %v, want exactly one settled:true", got)
	}
}

// multiple ready hooks are all run, in registration order, before the window
// closes and the state flips up
func TestMultipleReadyHooksRunInOrder(t *testing.T) {
	srv := healthServer(t, http.StatusOK)
	log := &hookLog{}
	tr := New(context.Background(), srv.URL, time.Second, Hooks{
		OnSettled: func(ready bool) { log.add(fmt.Sprint("settled:", ready)) },
	})
	tr.OnReady(func() { log.add("first") })
	tr.OnReady(func() { log.add("second") })
	tr.OnReady(func() { log.add("third") })
	tr.MarkDown("restart")
	tr.WaitForReady("restart")
	want := []string{"first", "second", "third", "settled:true"}
	got := log.snapshot()
	if len(got) != len(want) {
		t.Fatalf("hooks = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("hooks = %v, want %v", got, want)
		}
	}
}

// a ready hook registered after the wait gave up never runs for that window
func TestReadyHookNotRunAfterGiveUp(t *testing.T) {
	srv := healthServer(t, http.StatusServiceUnavailable)
	log := &hookLog{}
	tr := New(context.Background(), srv.URL, 100*time.Millisecond, Hooks{
		OnSettled: func(ready bool) { log.add(fmt.Sprint("settled:", ready)) },
	})
	tr.OnReady(func() { log.add("ready") })
	tr.MarkDown("probe")
	tr.WaitForReady("probe")
	if got := log.snapshot(); len(got) != 1 || got[0] != "settled:false" {
		t.Fatalf("hooks = %v, want exactly one settled:false (no ready hook)", got)
	}
}

// without a probe target the window stays open until it is settled explicitly
// (WaitForReady returns immediately)
func TestNoBackendKeepsWindowUntilSettle(t *testing.T) {
	tr := New(context.Background(), "", time.Second, Hooks{})
	tr.MarkDown("errguard")
	tr.WaitForReady("errguard")
	if !tr.Restarting() {
		t.Fatal("the window must stay open when there is nothing to probe")
	}
	tr.Settle()
	if tr.Restarting() {
		t.Fatal("Settle must close the window")
	}
}
