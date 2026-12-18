package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Arvinlabs/llama-supervisor/internal/command"
	"github.com/Arvinlabs/llama-supervisor/internal/config"
	"github.com/Arvinlabs/llama-supervisor/internal/debug"
	"github.com/Arvinlabs/llama-supervisor/internal/probe"
	"github.com/Arvinlabs/llama-supervisor/internal/proxy"
	"github.com/Arvinlabs/llama-supervisor/internal/watchdog"
)

// Version information set during build via -ldflags (see Makefile)
var (
	Version   = "dev"
	BuildTime = "unknown"
)

var (
	cfgPath = flag.String("config", "config.yaml", "path to the config file")
	showVer = flag.Bool("version", false, "print version information and exit")
)

// printVersion prints the build version information
func printVersion() {
	fmt.Printf("llama-supervisor %s\n", Version)
	fmt.Printf("Build Time: %s\n", BuildTime)
	fmt.Printf("Go Version: %s\n", runtime.Version())
	fmt.Printf("Platform: %s/%s\n", runtime.GOOS, runtime.GOARCH)
}

func main() {
	flag.Parse()
	if *showVer {
		printVersion()
		return
	}
	cfg, err := config.LoadConfig(*cfgPath)
	if err != nil {
		log.Fatalf("load config: %v", err)
	}

	// Root ctx: signal-driven, inherited globally (startup command, probes and request contexts all derive from it)
	ctx, stopSignal := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignal()

	log.Printf("llama-supervisor %s (built %s, %s)", Version, BuildTime, runtime.Version())
	log.Printf("[config] listen network=%s", config.NetworkOf(cfg))
	log.Print("[config] apiKey=" + config.SecretMask(cfg.ApiKey))
	log.Printf("[config] backend health probe: interval=%ds", int(config.HealthInterval(cfg).Seconds()))

	if cfg.Restart.Enabled() {
		log.Printf("[config] restart enabled: interval=%ds",
			int(config.RestartInterval(cfg).Seconds()))
		log.Print("[config] restart command: " + cfg.Restart.Command)
	} else {
		log.Print("[config] restart disabled")
	}
	if cfg.Probe.Enabled() {
		pc := probe.BuildProbeConfig(cfg.Probe, cfg.ApiKey)
		log.Printf("[config] probe enabled: interval=%ds model=%q maxTokens=%d repeatLimit=%d repeatChars=%q successLimit=%d timeout=%ds",
			int(config.ProbeInterval(cfg).Seconds()), pc.Model, pc.MaxTokens, pc.RepeatLimit, pc.RepeatChars, pc.SuccessLimit, int(pc.Timeout.Seconds()))
		log.Print("[config] probe command: " + cfg.Probe.Command)
	} else {
		log.Print("[config] probe disabled")
	}
	if cfg.Watchdog.Enabled() {
		wc := watchdog.BuildWatchdogConfig(cfg.Watchdog)
		draft := "off"
		if wc.MinDraftRate > 0 {
			draft = fmt.Sprintf("%.3f/%d", wc.MinDraftRate, wc.DraftTimes)
		}
		log.Printf("[config] watchdog enabled: interval=%ds maxRate=%gt/s times=%d minDraftRate=%s repeatLimit=%d repeatChars=%q pause=%ds",
			int(wc.Interval.Seconds()), wc.MaxRate, wc.Times, draft, wc.RepeatLimit, wc.RepeatChars, int(wc.Pause.Seconds()))
		log.Print("[config] watchdog command: " + cfg.Watchdog.Command)
	} else {
		log.Print("[config] watchdog disabled")
	}
	if cfg.Request.Enabled() {
		var feats []string
		if len(cfg.Request.VirtualKeys) > 0 {
			feats = append(feats, "virtualKeys("+strconv.Itoa(len(cfg.Request.VirtualKeys))+")")
		}
		if cfg.Request.PrefixCache {
			feats = append(feats, "prefixCache")
		}
		log.Printf("[config] request enabled: %s", strings.Join(feats, ", "))
	} else {
		log.Print("[config] request disabled")
	}
	if cfg.Thinking.Enabled() {
		log.Printf("[config] thinking enabled: %d rule(s); preloads the backend model (GET /props model_path) and rewrites the thinking level field per model", len(cfg.Thinking.Rules))
		for _, r := range cfg.Thinking.Rules {
			field := r.Field
			if field == "" {
				field = "reasoning_effort"
			}
			log.Printf("[config] thinking rule: model=%q field=%s mapping=%v", r.Model, field, r.Mapping)
		}
	} else {
		log.Print("[config] thinking disabled")
	}
	if cfg.Anthropic.Enabled() {
		log.Print("[config] anthropic enabled: /v1/messages proxied via the OpenAI pipeline")
	} else {
		log.Print("[config] anthropic disabled")
	}
	if cfg.Locations.Enabled() {
		log.Printf("[config] locations enabled: %d rule(s) proxying path groups to dedicated backends", len(cfg.Locations.Rules))
		for i, r := range cfg.Locations.Rules {
			var names []string
			for k := range r.Headers {
				names = append(names, k)
			}
			sort.Strings(names)
			log.Printf("[config] locations rule %d: paths=%v backend=%s headers=%v", i, r.Paths, r.Backend, names)
		}
	} else {
		log.Print("[config] locations disabled")
	}
	if cfg.Cloud.Enabled() {
		conc := "unlimited"
		if cfg.Cloud.MaxConcurrency > 0 {
			conc = strconv.Itoa(cfg.Cloud.MaxConcurrency)
		}
		log.Printf("[config] cloud enabled: baseUrl=%s model=%q key=%s threshold=%.2f outputReserve=%d localMaxTokens=%d maxConcurrency=%s fallback=%v",
			cfg.Cloud.BaseURL, cfg.Cloud.Model, config.SecretMask(cfg.Cloud.APIKey),
			config.CloudThreshold(cfg), config.CloudOutputReserve(cfg),
			cfg.Cloud.LocalMaxTokens, conc, config.CloudFallback(cfg))
	} else {
		log.Print("[config] cloud disabled")
	}
	if cfg.Stats.Enabled() {
		log.Printf("[config] stats enabled: savePath=%s retainDays=%d page=/stats", cfg.Stats.SavePath, config.StatsRetainDays(cfg))
		if cfg.Stats.StartCommand != "" {
			log.Print("[config] stats start command: " + cfg.Stats.StartCommand)
		}
		if cfg.Stats.StopCommand != "" {
			log.Print("[config] stats stop command: " + cfg.Stats.StopCommand)
		}
	} else {
		log.Print("[config] stats disabled")
	}
	if cfg.Debug.Enabled() {
		d := cfg.Debug
		if d.Path == "" {
			d.Path = debug.DefaultDebugPath
		}
		log.Printf("[config] debug enabled: path=%s", d.Path)
		log.Print("[config] debug command: " + d.Command)
		if d.SavePath != "" {
			log.Print("[config] debug: saving inbound proxied requests to " + d.SavePath)
		}
		if d.OutSavePath != "" {
			log.Print("[config] debug: saving outbound proxied requests to " + d.OutSavePath)
		}
		if d.RespSavePath != "" {
			log.Print("[config] debug: saving backend responses to " + d.RespSavePath)
		}
	} else {
		log.Print("[config] debug disabled")
	}
	if cfg.Lazy.Enabled() {
		mode := "asynchronous (the request is not blocked by the start)"
		if cfg.Lazy.SyncEnabled() {
			mode = "synchronous (the request that triggers a start waits for the backend to be ready)"
		}
		log.Printf("[config] lazy enabled: idleStop=%ds start=%s", int(config.LazyInterval(cfg).Seconds()), mode)
		if cfg.Lazy.ActiveDays != "" {
			log.Printf("[config] lazy active days: %s (%s)", cfg.Lazy.ActiveDays, cfg.Lazy.ActiveDaysSchedule())
		}
		log.Print("[config] lazy start command: " + cfg.Lazy.StartCommand)
		log.Print("[config] lazy stop command: " + cfg.Lazy.StopCommand)
		if cfg.Lazy.SlotCache {
			log.Printf("[config] lazy slot cache enabled: all slots, file template %s (saved before stop, restored after start)", cfg.Lazy.CacheFileName())
		}
	} else {
		log.Print("[config] lazy disabled")
	}
	if cfg.ErrGuard.Enabled() {
		scope := "no pattern (never triggers)"
		if n := len(cfg.ErrGuard.Patterns); n > 0 {
			scope = fmt.Sprintf("%d pattern(s)", n)
		}
		log.Printf("[config] errguard enabled: match=%s cooldown=%s", scope, cfg.ErrGuard.EffectiveCooldown())
		for _, p := range cfg.ErrGuard.Patterns {
			log.Print("[config] errguard pattern: " + p)
		}
		log.Print("[config] errguard command: " + cfg.ErrGuard.Command)
	} else {
		log.Print("[config] errguard disabled")
	}

	// startup command (restricted to the configured weekdays by
	// startupCommandActiveDays, when set)
	if cfg.StartupCommand != "" {
		if sched := config.StartupSchedule(cfg); sched != nil && !sched.Active(time.Now()) {
			log.Printf("[config] startup command skipped: today (%s) is not in startupCommandActiveDays %q (active: %s)",
				time.Now().Format("Monday"), sched.Spec(), sched)
		} else {
			command.RunCommand(ctx, "startup", cfg.StartupCommand)
		}
	}

	// create the supervisor and start the background checkers
	sup := proxy.New(cfg, ctx)
	sup.StartBackground(ctx)

	network := config.NetworkOf(cfg)
	ln, err := net.Listen(network, net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port)))
	if err != nil {
		log.Fatalf("listen %s %s:%d failed: %v", network, cfg.Host, cfg.Port, err)
	}
	log.Printf("supervisor listening on http://%s:%d -> %s", cfg.Host, cfg.Port, cfg.Backend)

	srv := &http.Server{
		// request contexts inherit the root ctx
		BaseContext: func(net.Listener) context.Context { return ctx },
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if sup.HandleDebug(w, r) || sup.HandleStats(w, r) || sup.HandleAnthropic(w, r) {
				return
			}
			// the idle trackers are refreshed inside ServeHTTP, for the requests that are
			// actually served by the local backend (a cloud-routed request is not)
			sup.ServeHTTP(w, r)
		}),
	}

	// close the server on exit signal
	go func() {
		<-ctx.Done()
		log.Print("received exit signal, shutting down")
		_ = srv.Close()
	}()

	_ = srv.Serve(ln)
}
