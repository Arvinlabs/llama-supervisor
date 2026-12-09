package lazy

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Arvinlabs/llama-supervisor/internal/config"
	"github.com/Arvinlabs/llama-supervisor/internal/lifecycle"
	"github.com/Arvinlabs/llama-supervisor/internal/schedule"
)

// healthState is a mutable stand-in for the supervisor's backend liveness tracker
type healthState struct {
	mu    sync.Mutex
	alive bool
}

func (h *healthState) up() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.alive
}

func (h *healthState) set(v bool) {
	h.mu.Lock()
	h.alive = v
	h.mu.Unlock()
}

// waitFor polls fn until it is true or the deadline passes
func waitFor(t *testing.T, what string, d time.Duration, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// newTracker wires a lifecycle tracker onto the health stub: a mark flips the
// stub down at once, a ready settle flips it up
func newTracker(ctx context.Context, backend string, h *healthState) *lifecycle.Tracker {
	return lifecycle.New(ctx, backend, time.Second, lifecycle.Hooks{
		OnDown: func(string) { h.set(false) },
		OnSettled: func(ready bool) {
			if ready {
				h.set(true)
			}
		},
	})
}

func newTestPolicy(t *testing.T, backend string, h *healthState) *Policy {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	g := &config.LazyGroup{Enable: true, Interval: 1, StartCommand: "true", StopCommand: "true"}
	return New(ctx, backend, g, time.Second, "", h.up, newTracker(ctx, backend, h))
}

// the start is async: the call returns immediately, the start command runs, and
// once the backend reports ready the health tracker is marked up at once
func TestStartAsyncRunsStartCommandAndMarksUp(t *testing.T) {
	health := &healthState{} // down
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		http.NotFound(w, r)
	}))
	defer backend.Close()

	marker := filepath.Join(t.TempDir(), "started")
	p := newTestPolicy(t, backend.URL, health)
	p.startCmd = "touch " + marker

	start := time.Now()
	if !p.StartAsync() {
		t.Fatal("StartAsync must trigger a start on a down backend")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("StartAsync blocked the request path for %s, it must return immediately", elapsed)
	}
	waitFor(t, "the start command to run", 5*time.Second, func() bool {
		_, err := os.Stat(marker)
		return err == nil
	})
	waitFor(t, "the health tracker to be marked up", 5*time.Second, health.up)
}

// a start is skipped when the backend is already up
func TestStartAsyncSkipsWhenUp(t *testing.T) {
	health := &healthState{alive: true}
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer backend.Close()

	marker := filepath.Join(t.TempDir(), "started")
	p := newTestPolicy(t, backend.URL, health)
	p.startCmd = "touch " + marker

	if p.StartAsync() {
		t.Fatal("StartAsync must not start an up backend")
	}
	time.Sleep(100 * time.Millisecond)
	if _, err := os.Stat(marker); err == nil {
		t.Fatal("the start command ran although the backend is up")
	}
}

// concurrent requests stack only one start command (deduplication is on the
// command itself, not on the readiness wait): once the command finished the
// next request can retry, even while the first readiness wait is still running
// because the backend did not load in time
func TestStartAsyncDedupesConcurrentCalls(t *testing.T) {
	health := &healthState{} // down
	// /health exists but the backend never reports ready (e.g. the model did
	// not load): the readiness wait keeps running until the ctx is canceled
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		http.NotFound(w, r)
	}))
	defer backend.Close()

	marker := filepath.Join(t.TempDir(), "started")
	p := newTestPolicy(t, backend.URL, health)
	p.startCmd = "sleep 0.3 && touch " + marker

	if !p.StartAsync() {
		t.Fatal("the first call must trigger a start")
	}
	if p.StartAsync() {
		t.Fatal("a concurrent call while the start command is running must not stack another start")
	}
	waitFor(t, "the start command to finish and clear the flag", 5*time.Second, func() bool {
		_, err := os.Stat(marker)
		if err != nil {
			return false
		}
		p.mu.Lock()
		defer p.mu.Unlock()
		return !p.starting
	})
	// still down and the first readiness wait is still running: the next
	// request retries the start command
	if !p.StartAsync() {
		t.Fatal("once the start command finished the next call must be able to start again")
	}
}

// a failed start command leaves the in-flight flag cleared, so a later request
// retries (it does not get stuck in a "starting" state forever)
func TestStartAsyncFailedCommandRetries(t *testing.T) {
	health := &healthState{}
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer backend.Close()

	p := newTestPolicy(t, backend.URL, health)
	p.startCmd = "exit 1"

	if !p.StartAsync() {
		t.Fatal("the first call must trigger a start")
	}
	waitFor(t, "the failed start to finish", 5*time.Second, func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		return !p.starting
	})
	if !p.StartAsync() {
		t.Fatal("after a failed start the next request must retry")
	}
}

// sync is on by default: an unset lazy.sync means the start waits
func TestSyncEnabledByDefault(t *testing.T) {
	health := &healthState{}
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer backend.Close()

	p := newTestPolicy(t, backend.URL, health)
	if !p.Sync() {
		t.Fatal("sync must be on when lazy.sync is unset")
	}
}

// lazy.sync: StartAndWait blocks until the start settles (start command +
// readiness wait) and reports the backend up
func TestStartAndWaitBlocksUntilReady(t *testing.T) {
	health := &healthState{} // down
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		http.NotFound(w, r)
	}))
	defer backend.Close()

	p := newTestPolicy(t, backend.URL, health)
	p.startCmd = "sleep 0.3"

	start := time.Now()
	if !p.StartAndWait(context.Background()) {
		t.Fatal("StartAndWait must report the backend up once the start settled")
	}
	if elapsed := time.Since(start); elapsed < 200*time.Millisecond {
		t.Fatalf("StartAndWait returned after %s, it must have waited for the start command", elapsed)
	}
	if !health.up() {
		t.Fatal("the health tracker must be marked up")
	}
}

// concurrent StartAndWait calls stack only one start: a call that arrives
// while a settle is in flight joins it instead of running the start command
// again (unlike StartAsync, whose deduplication is on the command alone)
func TestStartAndWaitConcurrentCallsJoinOneSettle(t *testing.T) {
	health := &healthState{}
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		http.NotFound(w, r)
	}))
	defer backend.Close()

	counter := filepath.Join(t.TempDir(), "count")
	p := newTestPolicy(t, backend.URL, health)
	p.startCmd = "sleep 0.3; echo x >> " + counter

	var wg sync.WaitGroup
	results := make([]bool, 3)
	for i := range results {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i] = p.StartAndWait(context.Background())
		}(i)
	}
	wg.Wait()
	for i, ok := range results {
		if !ok {
			t.Fatalf("call %d: StartAndWait must report the backend up", i)
		}
	}
	data, err := os.ReadFile(counter)
	if err != nil {
		t.Fatalf("read counter: %v", err)
	}
	if n := strings.Count(string(data), "x"); n != 1 {
		t.Fatalf("start command ran %d times, want 1 (concurrent calls must join one settle)", n)
	}
}

// a failed start command reports down (no stuck waiters), and a later request
// retries the start
func TestStartAndWaitFailedStartRetries(t *testing.T) {
	health := &healthState{}
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		http.NotFound(w, r)
	}))
	defer backend.Close()

	p := newTestPolicy(t, backend.URL, health)
	p.startCmd = "exit 1"

	if p.StartAndWait(context.Background()) {
		t.Fatal("StartAndWait must report down after a failed start command")
	}
	p.startCmd = "true" // the backend can be started on the retry
	if !p.StartAndWait(context.Background()) {
		t.Fatal("the next call must retry the start and report up")
	}
}

// a waiting request gives up when its own ctx is canceled (client disconnect);
// the settle is server-level and keeps running, marking the tracker up later
func TestStartAndWaitGivesUpOnCanceledCtx(t *testing.T) {
	health := &healthState{}
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		http.NotFound(w, r)
	}))
	defer backend.Close()

	p := newTestPolicy(t, backend.URL, health)
	p.startCmd = "sleep 0.5"

	reqCtx, reqCancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(50 * time.Millisecond)
		reqCancel()
	}()
	if p.StartAndWait(reqCtx) {
		t.Fatal("StartAndWait must give up when the request ctx is canceled")
	}
	waitFor(t, "the health tracker to be marked up", 5*time.Second, health.up)
}

// the stop is lazy too: nothing happens before the first request (even after a
// long silence), the first request arms the window, the crossing runs the stop
// command once, and the timer pauses until the next request
func TestConsumeIdleStopsBackendAfterIdleWindow(t *testing.T) {
	health := &healthState{alive: true}
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer backend.Close()

	marker := filepath.Join(t.TempDir(), "stopped")
	p := newTestPolicy(t, backend.URL, health)
	p.stopCmd = "touch " + marker

	// no traffic at all, far beyond the window: the lazy timer never started
	time.Sleep(50 * time.Millisecond)
	p.ConsumeIdle()
	if _, err := os.Stat(marker); err == nil {
		t.Fatal("the stop command ran without any prior request")
	}

	// the first request arms the window; inside the window nothing happens
	p.OnHTTPRequest()
	p.ConsumeIdle()
	if _, err := os.Stat(marker); err == nil {
		t.Fatal("the stop command ran inside the idle window")
	}

	// the window crosses: the stop command runs and marks the tracker down
	p.tracker.ForceDue()
	if !p.ConsumeIdle() {
		t.Fatal("ConsumeIdle must run the stop command when the window is crossed")
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatal("the stop command did not run")
	}
	waitFor(t, "the health tracker to be marked down", 2*time.Second, func() bool {
		return !health.up()
	})

	// paused after the trigger: silence alone must not run it again
	p.ConsumeIdle()
	if _, err := os.Stat(marker); err != nil {
		t.Fatal("the timer must stay paused after a trigger until the next request")
	}
}

// a request after a stop re-arms the window, so the cycle can repeat
func TestConsumeIdleRearmsAfterNextRequest(t *testing.T) {
	health := &healthState{alive: true}
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer backend.Close()

	p := newTestPolicy(t, backend.URL, health)
	p.stopCmd = "true"

	p.OnHTTPRequest()
	p.tracker.ForceDue()
	if !p.ConsumeIdle() {
		t.Fatal("the first crossing must trigger")
	}
	p.ConsumeIdle()
	// a new request resumes the timing, and the next crossing triggers again
	p.OnHTTPRequest()
	p.tracker.ForceDue()
	if !p.ConsumeIdle() {
		t.Fatal("after a new request the next crossing must trigger again")
	}
}

// dayNameAfterToday returns the name of a weekday that is never today
func dayNameAfterToday() string {
	names := [...]string{"sun", "mon", "tue", "wed", "thu", "fri", "sat"}
	return names[(int(time.Now().Weekday())+1)%7]
}

// the stop is gated by active days too: on an inactive day the crossed idle
// window does not run the stop command (the backend is left as it is)
func TestStopSkippedOnInactiveDay(t *testing.T) {
	health := &healthState{alive: true}
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer backend.Close()

	marker := filepath.Join(t.TempDir(), "stopped")
	p := newTestPolicy(t, backend.URL, health)
	p.stopCmd = "touch " + marker
	p.sched, _ = schedule.Parse(dayNameAfterToday()) // today is not active

	p.OnHTTPRequest()
	p.tracker.ForceDue() // the idle window is crossed
	if p.ConsumeIdle() {
		t.Fatal("ConsumeIdle must report no command ran on an inactive day")
	}
	if _, err := os.Stat(marker); err == nil {
		t.Fatal("the stop command ran on an inactive day")
	}
	if !health.up() {
		t.Fatal("the backend must be left up when the stop is skipped")
	}
}

// when the prompt cache is enabled, a started backend that becomes ready gets
// the cache of every slot (the list from GET /slots) restored (POST
// /slots/{id}?action=restore, the {id} template file name per slot)
func TestStartRestoresPromptCacheWhenReady(t *testing.T) {
	health := &healthState{} // down
	var mu sync.Mutex
	var restored map[string]string // slot path -> file name
	var gotAuth string
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.URL.Path == "/slots" {
			w.Write([]byte(`[{"id":2},{"id":3}]`))
			return
		}
		if (r.URL.Path == "/slots/2" || r.URL.Path == "/slots/3") && r.URL.Query().Get("action") == "restore" {
			data, _ := io.ReadAll(r.Body)
			mu.Lock()
			if restored == nil {
				restored = map[string]string{}
			}
			restored[r.URL.Path] = string(data)
			gotAuth = r.Header.Get("Authorization")
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			w.Write([]byte(`{"n_restored":123}`))
			return
		}
		http.NotFound(w, r)
	}))
	defer backend.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	g := &config.LazyGroup{
		Enable: true, Interval: 1, StartCommand: "true", StopCommand: "true",
		SlotCache: true, CacheFile: "my_cache_{id}.bin",
	}
	p := New(ctx, backend.URL, g, time.Second, "sekret", health.up, newTracker(ctx, backend.URL, health))

	if !p.StartAsync() {
		t.Fatal("StartAsync must trigger a start on a down backend")
	}
	waitFor(t, "both slot restores", 5*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(restored) == 2
	})
	mu.Lock()
	defer mu.Unlock()
	if want := `{"filename":"my_cache_2.bin"}`; restored["/slots/2"] != want {
		t.Fatalf("restore for slot 2 = %q, want %q", restored["/slots/2"], want)
	}
	if want := `{"filename":"my_cache_3.bin"}`; restored["/slots/3"] != want {
		t.Fatalf("restore for slot 3 = %q, want %q", restored["/slots/3"], want)
	}
	if gotAuth != "Bearer sekret" {
		t.Fatalf("restore auth = %q, want %q", gotAuth, "Bearer sekret")
	}
	// the tracker is marked up only after the restores finished
	waitFor(t, "the health tracker to be marked up", 5*time.Second, health.up)
}

// when the prompt cache is enabled, the idle stop saves the cache of every
// slot (POST /slots/{id}?action=save, default slot_{id}.bin names) before
// running the stop command
func TestStopSavesPromptCacheFirst(t *testing.T) {
	health := &healthState{alive: true}
	var mu sync.Mutex
	var saved map[string]string // slot path -> file name
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/slots" {
			w.Write([]byte(`[{"id":0},{"id":1}]`))
			return
		}
		if (r.URL.Path == "/slots/0" || r.URL.Path == "/slots/1") && r.URL.Query().Get("action") == "save" {
			data, _ := io.ReadAll(r.Body)
			mu.Lock()
			if saved == nil {
				saved = map[string]string{}
			}
			saved[r.URL.Path] = string(data)
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			w.Write([]byte(`{"n_saved":42}`))
			return
		}
		http.NotFound(w, r)
	}))
	defer backend.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	g := &config.LazyGroup{
		Enable: true, Interval: 1, StartCommand: "true", StopCommand: "true",
		SlotCache: true, // default file template
	}
	p := New(ctx, backend.URL, g, time.Second, "", health.up, newTracker(ctx, backend.URL, health))
	p.stopCmd = "true"

	p.OnHTTPRequest()
	p.tracker.ForceDue()
	if !p.ConsumeIdle() {
		t.Fatal("ConsumeIdle must run the stop command when the window is crossed")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(saved) != 2 {
		t.Fatalf("saves = %v, want both slots", saved)
	}
	if want := `{"filename":"slot_0.bin"}`; saved["/slots/0"] != want {
		t.Fatalf("save for slot 0 = %q, want %q", saved["/slots/0"], want)
	}
	if want := `{"filename":"slot_1.bin"}`; saved["/slots/1"] != want {
		t.Fatalf("save for slot 1 = %q, want %q", saved["/slots/1"], want)
	}
}

// when listing the slots fails (e.g. the backend runs with --no-slots), the
// cache save/restore is skipped and the lifecycle proceeds
func TestCacheSkippedWhenSlotListFails(t *testing.T) {
	health := &healthState{alive: true}
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.NotFound(w, r)
	}))
	defer backend.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	g := &config.LazyGroup{
		Enable: true, Interval: 1, StartCommand: "true", StopCommand: "true",
		SlotCache: true,
	}
	p := New(ctx, backend.URL, g, time.Second, "", health.up, newTracker(ctx, backend.URL, health))
	p.stopCmd = "true"

	p.OnHTTPRequest()
	p.tracker.ForceDue()
	if !p.ConsumeIdle() {
		t.Fatal("the stop must proceed even when the slot list cannot be fetched")
	}
	waitFor(t, "the health tracker to be marked down", 2*time.Second, func() bool {
		return !health.up()
	})
}

// without the prompt cache switch nothing is saved on stop nor restored on start
func TestNoCacheTrafficWhenDisabled(t *testing.T) {
	health := &healthState{} // down
	var mu sync.Mutex
	cacheCalls := 0
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		if strings.HasPrefix(r.URL.Path, "/slots/") {
			mu.Lock()
			cacheCalls++
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			return
		}
		http.NotFound(w, r)
	}))
	defer backend.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	g := &config.LazyGroup{Enable: true, Interval: 1, StartCommand: "true", StopCommand: "true"}
	p := New(ctx, backend.URL, g, time.Second, "", health.up, newTracker(ctx, backend.URL, health))

	p.StartAsync()
	waitFor(t, "the health tracker to be marked up", 5*time.Second, health.up)

	health.alive = true
	p.OnHTTPRequest()
	p.tracker.ForceDue()
	p.ConsumeIdle()

	mu.Lock()
	defer mu.Unlock()
	if cacheCalls != 0 {
		t.Fatalf("cache calls = %d, want 0 with the switch off", cacheCalls)
	}
}
