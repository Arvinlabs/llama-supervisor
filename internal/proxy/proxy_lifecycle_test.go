package proxy

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Arvinlabs/llama-supervisor/internal/config"
	"github.com/Arvinlabs/llama-supervisor/internal/lifecycle"
)

// the shared lifecycle gate: a mark flips the health state down at once, the
// poller does not settle it while the window is open even though the port is
// reachable (an in-place restart keeps the listener up while the model
// reloads), and once the window is settled the reachable port settles the
// state back to up
func TestPollHealthHoldsDownDuringRestartWindow(t *testing.T) {
	dialSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer dialSrv.Close()

	cfg := cloudTestConfig(dialSrv.URL, dialSrv.URL, func(g *config.CloudGroup) { g.Enable = false })
	sup := New(cfg, context.Background())
	sup.health = &backendHealth{alive: true}
	sup.healthInterval = 100 * time.Millisecond
	sup.setBackendDialAddr(dialSrv.Listener.Addr().String())
	// a tracker wired onto this test's health state
	sup.lifecycle = lifecycle.New(context.Background(), dialSrv.URL, time.Second, lifecycle.Hooks{
		OnDown: func(string) {
			if sup.health.up() {
				sup.health.set(false)
			}
		},
	})

	// the mark flips the state down at once, not at the next poll tick
	sup.lifecycle.MarkDown("watchdog")
	if sup.health.up() {
		t.Fatal("a mark must flip the health state down at once")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go sup.pollHealth(ctx)

	// poll ticks see the reachable port but the window is open: the state stays down
	time.Sleep(300 * time.Millisecond)
	if sup.health.up() {
		t.Fatal("the poller must not settle the state while the lifecycle window is open")
	}

	// once the window is settled the reachable port settles the state back to up
	sup.lifecycle.Settle()
	time.Sleep(300 * time.Millisecond)
	if !sup.health.up() {
		t.Fatal("after the window is settled a reachable backend must settle back to up")
	}
}
