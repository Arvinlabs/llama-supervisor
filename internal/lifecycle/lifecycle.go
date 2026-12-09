// Package lifecycle is the shared "backend is down" gate: whenever any
// supervisor policy (restart, probe, watchdog, errguard, lazy) runs its
// start/stop/restart command it marks the backend down with MarkDown, and
// (unless the backend is meant to stay down) settles the window with
// WaitForReady: it probes the backend's /health until the service is truly
// ready, then closes the window and flips the state up (the registered ready
// hooks run first, so preparations like a prompt-cache restore complete
// before the backend serves).
// When the wait gives up (or Settle is called) the window closes and the
// health poller settles the state from the port instead. While a window is
// open the backend counts as down (OnDown flips the health tracker at once),
// and the health poller does not settle the state - an in-place restart can
// keep the port listening while the model reloads, so the port alone must not
// flip the backend back up during the window.
package lifecycle

import (
	"context"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"
)

const (
	// ReadyWaitTimeout bounds a readiness wait: a very slow model load just
	// defers the settle to the regular health poller
	ReadyWaitTimeout = 10 * time.Minute
	// probeInterval is the gap between two readiness probes
	probeInterval = 500 * time.Millisecond
	// probeTimeout bounds one readiness probe request
	probeTimeout = 5 * time.Second
)

// Hooks are the state transitions the tracker's owner cares about (all may be
// nil); they run outside the tracker lock
type Hooks struct {
	// OnDown runs when a window opens (the source label is passed): flip the
	// state down at once instead of waiting for the next poll tick
	OnDown func(source string)
	// OnSettled runs when the window closes: ready=true means the readiness
	// probe settled the backend up; ready=false means the wait gave up or was
	// settled explicitly and the health poller settles the state from the port
	OnSettled func(ready bool)
}

// Tracker tracks the shared "backend is down" state; it is safe for concurrent
// use (marks arrive from request paths, stream copies and background tickers
// alike, and a newer mark supersedes an in-flight readiness wait)
type Tracker struct {
	mu      sync.Mutex
	ctx     context.Context // server-level ctx: the readiness wait dies on shutdown
	backend string          // backend base URL (the readiness probe target); "" disables probing
	wait    time.Duration   // bound on a readiness wait (ReadyWaitTimeout in production)
	hooks   Hooks
	held    bool   // a down window is open
	source  string // the policy that opened the current window
	gen     uint64 // probe generation: a mark or a settle invalidates in-flight waits
	// readyHooks run when the readiness probe reports the backend ready, before
	// the window closes and OnSettled(true) fires: they prepare the backend
	// before it serves traffic (e.g. the lazy prompt-cache restore); any number
	// of registrants may add one, they run in registration order
	readyHooks []func()
}

// New creates the tracker; ctx is the server-level context, backend is the
// base URL probed for readiness ("" disables probing: windows then close only
// via Settle), wait bounds a readiness wait, hooks are the state transitions
func New(ctx context.Context, backend string, wait time.Duration, hooks Hooks) *Tracker {
	return &Tracker{ctx: ctx, backend: strings.TrimRight(backend, "/"), wait: wait, hooks: hooks}
}

// OnReady registers a callback that runs when the readiness probe reports the
// backend ready, before the window closes and OnSettled(true) fires: prepare
// the backend before it serves traffic. Any number of registrants may add a
// hook (the lazy policy uses one for the prompt-cache restore); they run in
// registration order, outside the tracker lock, and a hook that panics or
// blocks holds up the settle (and with it the state flip up)
func (t *Tracker) OnReady(fn func()) {
	t.mu.Lock()
	t.readyHooks = append(t.readyHooks, fn)
	t.mu.Unlock()
}

// MarkDown opens the down window for source: the backend counts as down until
// the window is settled (WaitForReady on success or give-up, or Settle). An
// in-flight readiness wait of an earlier window is invalidated
func (t *Tracker) MarkDown(source string) {
	t.mu.Lock()
	t.held = true
	t.source = source
	t.gen++
	onDown := t.hooks.OnDown
	t.mu.Unlock()
	log.Printf("[lifecycle] %s: backend marked down", source)
	if onDown != nil {
		onDown(source)
	}
}

// WaitForReady probes the backend /health until the service is truly ready
// (2xx), then closes the window: the ready hook runs first (so the backend
// only serves traffic once it is fully prepared), then the state flips up.
// It is bounded by the tracker's wait: when the wait gives up (or the server
// shuts down) the window closes and the health poller settles the state from
// the port instead. It blocks until the wait ends, so it must not run on a
// path that must stay responsive. A newer mark supersedes the wait: the
// superseded wait returns without touching the state
func (t *Tracker) WaitForReady(source string) {
	t.mu.Lock()
	backend := t.backend
	gen := t.gen
	t.mu.Unlock()
	if backend == "" {
		log.Printf("[lifecycle] %s: no backend to probe, the window stays until it is settled", source)
		return
	}
	ctx, cancel := context.WithTimeout(t.ctx, t.wait)
	defer cancel()
	log.Printf("[lifecycle] %s: waiting for %s/health to be ready (bounded by %s)", source, backend, t.wait)
	for {
		if t.stale(gen) {
			log.Printf("[lifecycle] %s: readiness wait superseded by a newer mark", source)
			return
		}
		if probeHealthy(ctx, backend) {
			t.mu.Lock()
			hooks := append([]func(){}, t.readyHooks...)
			t.mu.Unlock()
			for _, fn := range hooks {
				fn()
			}
			t.finish(gen, source, true)
			return
		}
		select {
		case <-time.After(probeInterval):
		case <-ctx.Done():
			if t.stale(gen) {
				return
			}
			log.Printf("[lifecycle] %s: readiness wait ended (%v); the health poller settles the state", source, ctx.Err())
			t.finish(gen, source, false)
			return
		}
	}
}

// SettleWhenReady starts the readiness wait in the background and returns
// immediately: it is for the fire-and-forget policies (restart, probe,
// watchdog, errguard) that run their command and must not block - the probe
// settles the window (ready hooks, then the state up) when the backend is
// ready, or gives up after the bound and hands the state to the health poller.
// A newer mark supersedes the background wait exactly like WaitForReady's
func (t *Tracker) SettleWhenReady(source string) {
	go t.WaitForReady(source)
}

// Settle closes the window without a readiness probe: the health poller
// settles the state from the port on its next tick. It is for transitions
// where no wait makes sense (a lazy stop: the backend is meant to stay down)
// and for failed commands that must not hold the window open. An in-flight
// readiness wait is invalidated. It is a no-op when no window is open
func (t *Tracker) Settle() {
	t.mu.Lock()
	held := t.held
	t.held = false
	t.gen++
	onSettled := t.hooks.OnSettled
	t.mu.Unlock()
	if !held {
		return
	}
	log.Print("[lifecycle] settled without a readiness probe: the health poller settles the state from the port")
	if onSettled != nil {
		onSettled(false)
	}
}

// Restarting reports whether a down window is currently open
func (t *Tracker) Restarting() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.held
}

// Source returns the label of the policy that opened the current window
func (t *Tracker) Source() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.source
}

// stale reports whether the probe generation is invalidated (a newer mark or
// a settle happened since the wait started)
func (t *Tracker) stale(gen uint64) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return gen != t.gen
}

// finish closes the window of the given generation (a no-op when the window
// was already closed or superseded) and runs the settled hook
func (t *Tracker) finish(gen uint64, source string, ready bool) {
	t.mu.Lock()
	if gen != t.gen || !t.held {
		t.mu.Unlock()
		return
	}
	t.held = false
	onSettled := t.hooks.OnSettled
	t.mu.Unlock()
	if ready {
		log.Printf("[lifecycle] %s settled: backend ready", source)
	}
	if onSettled != nil {
		onSettled(ready)
	}
}

// probeHealthy reports whether the backend /health answers with a 2xx
func probeHealthy(ctx context.Context, backend string) bool {
	cctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(cctx, http.MethodGet, backend+"/health", nil)
	if err != nil {
		return false
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	return resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices
}
