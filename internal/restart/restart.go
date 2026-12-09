package restart

import (
	"context"
	"time"

	"github.com/Arvinlabs/llama-supervisor/internal/command"
	"github.com/Arvinlabs/llama-supervisor/internal/config"
	"github.com/Arvinlabs/llama-supervisor/internal/idle"
	"github.com/Arvinlabs/llama-supervisor/internal/lifecycle"
)

// Policy restart strategy: run restart.command when the idle timeout is crossed.
// Timing starts only after the first request; as long as requests keep coming the window extends;
// after a trigger timing is paused (no timing without requests) and restarts on the next request
type Policy struct {
	tracker *idle.Tracker
	command string
	lc      *lifecycle.Tracker // shared restart gate (nil when not wired): the backend is reported down while the command runs
}

func New(g *config.RestartGroup, interval time.Duration, lc *lifecycle.Tracker) *Policy {
	r := &Policy{command: g.Command, lc: lc}
	r.tracker = idle.NewLazy(interval, func(ctx context.Context) bool {
		return r.runRestart(ctx)
	})
	return r
}

// runRestart marks the backend down (the shared lifecycle gate), runs the
// restart command, and hands the readiness settle to the tracker in the
// background (it does not wait: the ticker must stay responsive); an empty
// command is a no-op
func (r *Policy) runRestart(ctx context.Context) bool {
	if r.command == "" {
		return false
	}
	if r.lc != nil {
		r.lc.MarkDown("restart")
	}
	ok := command.RunCommand(ctx, "restart", r.command)
	if r.lc != nil {
		r.lc.SettleWhenReady("restart")
	}
	return ok
}

func (r *Policy) OnHTTPRequest() {
	r.tracker.OnHTTPRequest()
}

func (r *Policy) ConsumeIdle(ctx context.Context) bool {
	return r.tracker.ConsumeIdle(ctx)
}
