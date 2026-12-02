// Package lazy implements the lazy backend lifecycle: the backend is started
// asynchronously by the first request that finds it down (the request itself is
// never blocked for the model load - it goes to the cloud fallback or a 502),
// and it is stopped when it has been idle for the configured time
package lazy

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Arvinlabs/llama-supervisor/internal/command"
	"github.com/Arvinlabs/llama-supervisor/internal/config"
	"github.com/Arvinlabs/llama-supervisor/internal/idle"
)

// readyWaitTimeout bounds the readiness wait after a start: a very slow model
// load just defers the health settle to the regular poller
const readyWaitTimeout = 10 * time.Minute

// cacheTimeout bounds a prompt cache save/restore request: a large context's
// KV cache is a big file, but the transfer itself is fast
const cacheTimeout = 5 * time.Minute

// Policy manages the backend lifecycle around traffic: an asynchronous start
// when the backend is down, and a stop when it has been idle for interval
type Policy struct {
	// ctx is the server-level ctx (driven by the exit signal); the start/stop
	// commands and the readiness wait do not follow any user request ctx, so a
	// user disconnect cannot cancel them
	ctx      context.Context
	tracker  *idle.Tracker // lazy idle tracker: timing starts only after the first local request
	backend  string        // backend base URL (for the readiness wait)
	startCmd string
	stopCmd  string
	up       func() bool // current backend liveness verdict (the supervisor health tracker)
	set      func(bool)  // force the liveness state once it is known (after a start/stop)

	// slot prompt cache support (when g.PromptCache): the cache is saved before
	// the idle stop and restored right after a started backend is ready
	promptCache bool
	cacheSlot   int
	cacheFile   string
	apiKey      string // global backend API key (not sent when empty)

	mu       sync.Mutex
	starting bool // a start command is in flight: concurrent requests do not stack start commands

	// settling (atomic int) is true while a start is being settled (the
	// readiness wait and the prompt-cache restore): the supervisor's health
	// poller must not mark the backend up in that window - the backend's port
	// is reachable long before its model and cache are ready
	settling int32
}

// SettleActive reports whether a start is being settled (readiness wait or
// prompt-cache restore in flight): the health poller must not force the
// liveness state up in that window (the settle marks it up once done)
func (l *Policy) SettleActive() bool {
	return atomic.LoadInt32(&l.settling) == 1
}

// New creates the policy; interval is the idle-stop threshold, up/set are the
// supervisor's health state accessors, apiKey is the global backend API key
func New(ctx context.Context, backend string, g *config.LazyGroup, interval time.Duration, apiKey string, up func() bool, set func(bool)) *Policy {
	l := &Policy{
		ctx:         ctx,
		backend:     backend,
		startCmd:    g.StartCommand,
		stopCmd:     g.StopCommand,
		up:          up,
		set:         set,
		promptCache: g.PromptCache,
		cacheSlot:   g.CacheSlot,
		cacheFile:   g.CacheFileName(),
		apiKey:      apiKey,
	}
	l.tracker = idle.NewLazy(interval, func(ctx context.Context) bool {
		return l.stopBackend()
	})
	return l
}

// OnHTTPRequest re-arms or extends the idle-stop window; it is called for the
// requests that actually use the local backend (never for a cloud-routed one)
func (l *Policy) OnHTTPRequest() {
	l.tracker.OnHTTPRequest()
}

// ConsumeIdle is called by the background ticker (once per second): when the
// idle-stop window has been crossed it runs the stop command and reports whether
// it did. Timing starts only after the first request and pauses after a
// trigger, so the stop never happens without prior traffic
func (l *Policy) ConsumeIdle() bool {
	return l.tracker.ConsumeIdle(l.ctx)
}

// StartAsync starts the backend asynchronously when the liveness tracker
// reports it down; it is called from the request path and returns immediately.
// The current request must not wait for the (possibly long) model load - it is
// routed to the cloud fallback or 502 as usual, and the requests after the
// backend is up go local again. Concurrent calls stack only one start command:
// the flag is held only while the command itself is running (not during the
// readiness wait, so a request after the command finished can always retry)
func (l *Policy) StartAsync() bool {
	l.mu.Lock()
	if l.up() || l.starting {
		l.mu.Unlock()
		return false
	}
	l.starting = true
	l.mu.Unlock()
	go l.startBackend()
	return true
}

// stopBackend runs the stop command (from the background ticker, off the
// request path) and marks the backend down as soon as it has run. When the
// prompt cache is enabled the slot's cache is saved (the backend must still be
// up for that) before the stop command runs; a save failure only logs - the
// backend is stopped anyway (a lost cache is better than a stuck backend)
func (l *Policy) stopBackend() bool {
	log.Printf("[lazy] idle timeout crossed, stopping the backend")
	if l.promptCache {
		l.cacheRequest("save")
	}
	if !command.RunCommand(l.ctx, "lazy-stop", l.stopCmd) {
		return false
	}
	l.set(false)
	log.Print("[lazy] backend stopped")
	return true
}

// startBackend runs the start command and then waits (bounded) for the backend
// to be truly ready, marking the health tracker up as soon as it is - so the
// routing decision does not have to wait for a full health-poll interval. The
// in-flight flag is released before the wait, so once the command finished the
// next request that still finds the backend down can retry
func (l *Policy) startBackend() {
	log.Print("[lazy] backend down, starting it asynchronously (the current requests are not waiting for it)")
	success := command.RunCommand(l.ctx, "lazy-start", l.startCmd)
	// release the flag before the readiness wait: once the command finished, the next
	// request that still finds the backend down must be able to retry
	l.mu.Lock()
	l.starting = false
	l.mu.Unlock()
	if !success {
		log.Print("[lazy] start command did not succeed; a later request will retry")
		return
	}
	l.waitReady()
}

// waitReady polls the backend /health every 0.5s until the service is truly
// ready (2xx), restores the prompt cache (when enabled), then marks the
// tracker up - so the backend only serves traffic once its cache is loaded;
// bounded by readyWaitTimeout, so a very slow model load just defers the
// settle to the regular health poller
func (l *Policy) waitReady() {
	atomic.StoreInt32(&l.settling, 1)
	defer atomic.StoreInt32(&l.settling, 0)
	ctx, cancel := context.WithTimeout(l.ctx, readyWaitTimeout)
	defer cancel()
	log.Printf("[lazy] waiting for backend %s to be ready", l.backend)
	client := &http.Client{Timeout: 5 * time.Second}
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, l.backend+"/health", nil)
		ok := false
		if err == nil {
			resp, err := client.Do(req)
			if err == nil {
				resp.Body.Close()
				ok = resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices
			}
		}
		if ok {
			log.Print("[lazy] backend ready")
			if l.promptCache {
				l.cacheRequest("restore")
			}
			l.set(true)
			return
		}
		select {
		case <-time.After(500 * time.Millisecond):
		case <-ctx.Done():
			log.Printf("[lazy] readiness wait ended (%v); the health poller will settle the state", ctx.Err())
			return
		}
	}
}

// cacheRequest saves (action "save", on the idle stop) or restores (action
// "restore", after a backend start) the configured slot's prompt cache via the
// backend's POST /slots/{id}?action= endpoint (the file lives in the backend's
// --slot-save-path directory); failures only log, they never block the
// lifecycle
func (l *Policy) cacheRequest(action string) {
	body, _ := json.Marshal(map[string]string{"filename": l.cacheFile})
	ctx, cancel := context.WithTimeout(l.ctx, cacheTimeout)
	defer cancel()
	url := fmt.Sprintf("%s/slots/%d?action=%s", l.backend, l.cacheSlot, action)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		log.Printf("[lazy] prompt cache %s failed: %v", action, err)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	if l.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+l.apiKey)
	}
	client := &http.Client{Timeout: cacheTimeout}
	resp, err := client.Do(req)
	if err != nil {
		log.Printf("[lazy] prompt cache %s failed (slot %d, %s): %v", action, l.cacheSlot, l.cacheFile, err)
		return
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
	if err != nil {
		log.Printf("[lazy] prompt cache %s failed (slot %d, %s): read response: %v", action, l.cacheSlot, l.cacheFile, err)
		return
	}
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		log.Printf("[lazy] prompt cache %s failed (slot %d, %s): HTTP %d: %s", action, l.cacheSlot, l.cacheFile, resp.StatusCode, data)
		return
	}
	log.Printf("[lazy] prompt cache %s done (slot %d, %s): %s", action, l.cacheSlot, l.cacheFile, data)
}
