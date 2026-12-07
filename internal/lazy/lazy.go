// Package lazy implements the lazy backend lifecycle: the backend is started
// by the first request that finds it down - synchronously (the request waits
// for the backend to be ready and is then served locally, the default) or
// asynchronously (the request goes to the cloud fallback or a 502) - and it is
// stopped when it has been idle for the configured time
package lazy

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Arvinlabs/llama-supervisor/internal/command"
	"github.com/Arvinlabs/llama-supervisor/internal/config"
	"github.com/Arvinlabs/llama-supervisor/internal/idle"
	"github.com/Arvinlabs/llama-supervisor/internal/schedule"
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

	// slot prompt cache support (when g.SlotCache): every slot's cache is saved
	// before the idle stop and restored right after a started backend is ready
	slotCache bool
	cacheFile string // file name template, {id} = the slot id
	apiKey    string // global backend API key (not sent when empty)
	syncStart bool   // a request that triggers a start waits for the backend to be ready (lazy.sync)
	// sched restricts the lazy lifecycle to certain weekdays (lazy.activeDays);
	// nil means active every day. On an inactive day both the request-driven
	// start and the idle stop are skipped
	sched *schedule.Schedule

	mu       sync.Mutex
	starting bool // a start command is in flight: concurrent requests do not stack start commands
	// settled is non-nil while a start is in flight (start command, readiness
	// wait, prompt-cache restore); it is closed by startBackend when the
	// settle finishes, so the synchronous waiters (StartAndWait) wake up exactly
	// once per settle
	settled chan struct{}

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

// Sync reports whether a request that triggers a start waits for the backend
// to be ready (lazy.sync, default true)
func (l *Policy) Sync() bool {
	return l.syncStart
}

// schedActive reports whether the lazy lifecycle is active today
// (lazy.activeDays); a nil schedule is active every day
func (l *Policy) schedActive() bool {
	return l.sched.Active(time.Now())
}

// New creates the policy; interval is the idle-stop threshold, up/set are the
// supervisor's health state accessors, apiKey is the global backend API key
func New(ctx context.Context, backend string, g *config.LazyGroup, interval time.Duration, apiKey string, up func() bool, set func(bool)) *Policy {
	l := &Policy{
		ctx:       ctx,
		backend:   backend,
		startCmd:  g.StartCommand,
		stopCmd:   g.StopCommand,
		up:        up,
		set:       set,
		slotCache: g.SlotCache,
		cacheFile: g.CacheFileName(),
		apiKey:    apiKey,
		syncStart: g.SyncEnabled(),
		sched:     g.ActiveDaysSchedule(),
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
	if !l.schedActive() {
		return false
	}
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

// StartAndWait is the lazy.sync=true path: it starts the backend (when the
// tracker reports it down) and waits for the settle to finish (start command,
// readiness wait, prompt-cache restore), reporting whether the backend is up.
// Concurrent calls stack only one start: a call that arrives while a settle is
// in flight simply joins it (unlike StartAsync, whose deduplication is on the
// start command alone). The wait does not follow the user request ctx for the
// start itself (the settle is server-level), but the waiting request gives up
// when its own ctx is done (client disconnect) - the settle keeps running in
// the background either way. A failed start or a readiness wait that gave up
// reports down, and the next request retries
func (l *Policy) StartAndWait(ctx context.Context) bool {
	l.mu.Lock()
	if l.up() {
		l.mu.Unlock()
		return true
	}
	if !l.schedActive() {
		l.mu.Unlock()
		return false
	}
	if l.settled == nil {
		l.settled = make(chan struct{})
		log.Print("[lazy] backend down, starting it synchronously (the current request waits for it to be ready)")
		go l.startBackend()
	}
	ch := l.settled
	l.mu.Unlock()
	select {
	case <-ch:
	case <-ctx.Done():
		log.Print("[lazy] the waiting request gave up, the start keeps settling in the background")
		return false
	}
	return l.up()
}

// stopBackend runs the stop command (from the background ticker, off the
// request path) and marks the backend down as soon as it has run. On an
// inactive day (lazy.activeDays) the stop is skipped, mirroring the start
// gate. When the prompt cache is enabled the slot's cache is saved (the
// backend must still be up for that) before the stop command runs; a save
// failure only logs - the backend is stopped anyway (a lost cache is better
// than a stuck backend)
func (l *Policy) stopBackend() bool {
	if l.sched != nil && !l.sched.Active(time.Now()) {
		return false
	}
	log.Printf("[lazy] idle timeout crossed, stopping the backend")
	if l.slotCache {
		l.cacheSlots("save")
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
		l.finishSettle()
		return
	}
	l.waitReady()
	l.finishSettle()
}

// finishSettle wakes the synchronous waiters (StartAndWait) that joined this
// settle and clears the channel, so the next down request starts a fresh one
func (l *Policy) finishSettle() {
	l.mu.Lock()
	if l.settled != nil {
		close(l.settled)
		l.settled = nil
	}
	l.mu.Unlock()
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
			if l.slotCache {
				l.cacheSlots("restore")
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

// cacheSlots saves (action "save", on the idle stop) or restores (action
// "restore", after a backend start) every backend slot's prompt cache: the slot
// list comes from GET /slots and each slot's cache goes to its own file (the
// cacheFile template with {id} replaced by the slot id, in the backend's
// --slot-save-path directory); failures only log, they never block the
// lifecycle
func (l *Policy) cacheSlots(action string) {
	ids, err := l.fetchSlotIDs()
	if err != nil {
		log.Printf("[lazy] slot cache %s skipped (cannot list the backend slots): %v", action, err)
		return
	}
	if len(ids) == 0 {
		log.Printf("[lazy] slot cache %s skipped: the backend reports no slots", action)
		return
	}
	for _, id := range ids {
		l.cacheRequest(action, id)
	}
}

// fetchSlotIDs lists the backend's slot ids (GET /slots)
func (l *Policy) fetchSlotIDs() ([]int, error) {
	ctx, cancel := context.WithTimeout(l.ctx, cacheTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, l.backend+"/slots", nil)
	if err != nil {
		return nil, err
	}
	if l.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+l.apiKey)
	}
	resp, err := (&http.Client{Timeout: cacheTimeout}).Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		data, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<10))
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, data)
	}
	var slots []struct {
		ID int `json:"id"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&slots); err != nil {
		return nil, fmt.Errorf("decode /slots: %w", err)
	}
	ids := make([]int, 0, len(slots))
	for _, s := range slots {
		ids = append(ids, s.ID)
	}
	return ids, nil
}

// cacheName renders the cache file name template for a slot ({id} = the slot id)
func (l *Policy) cacheName(id int) string {
	return strings.ReplaceAll(l.cacheFile, "{id}", strconv.Itoa(id))
}

// cacheRequest saves or restores one slot's prompt cache via the backend's
// POST /slots/{id}?action= endpoint (the file lives in the backend's
// --slot-save-path directory); failures only log, they never block the lifecycle
func (l *Policy) cacheRequest(action string, id int) {
	name := l.cacheName(id)
	body, _ := json.Marshal(map[string]string{"filename": name})
	ctx, cancel := context.WithTimeout(l.ctx, cacheTimeout)
	defer cancel()
	url := fmt.Sprintf("%s/slots/%d?action=%s", l.backend, id, action)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		log.Printf("[lazy] slot cache %s failed (slot %d, %s): %v", action, id, name, err)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	if l.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+l.apiKey)
	}
	client := &http.Client{Timeout: cacheTimeout}
	resp, err := client.Do(req)
	if err != nil {
		log.Printf("[lazy] slot cache %s failed (slot %d, %s): %v", action, id, name, err)
		return
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
	if err != nil {
		log.Printf("[lazy] slot cache %s failed (slot %d, %s): read response: %v", action, id, name, err)
		return
	}
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		log.Printf("[lazy] slot cache %s failed (slot %d, %s): HTTP %d: %s", action, id, name, resp.StatusCode, data)
		return
	}
	log.Printf("[lazy] slot cache %s done (slot %d, %s): %s", action, id, name, data)
}
