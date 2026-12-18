package config

import (
	"fmt"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/Arvinlabs/llama-supervisor/internal/schedule"
)

const defaultInterval = 600 * time.Second

// RestartGroup restart config; Enable true means enabled
type RestartGroup struct {
	Enable   bool   `yaml:"enable"`   // whether enabled
	Interval int    `yaml:"interval"` // idle seconds before triggering, default 600
	Command  string `yaml:"command"`  // command run on timeout
}

func (g *RestartGroup) Enabled() bool {
	return g != nil && g.Enable
}

// ProbeGroup probe config; Enable true means enabled
type ProbeGroup struct {
	Enable       bool   `yaml:"enable"`       // whether enabled
	Interval     int    `yaml:"interval"`     // idle seconds before triggering, default 600
	Command      string `yaml:"command"`      // command run after the probe declares unhealthy
	Model        string `yaml:"model"`        // probe model name, default "default"
	Prompt       string `yaml:"prompt"`       // probe prompt, default "hi"
	MaxTokens    int    `yaml:"maxTokens"`    // max generated tokens for the probe, default 64
	RepeatLimit  int    `yaml:"repeatLimit"`  // repeated-tail threshold for declaring unhealthy, default 10
	RepeatChars  string `yaml:"repeatChars"`  // whitelist: only these characters' consecutive repetition counts as degenerate; empty (default) means any character
	SuccessLimit int    `yaml:"successLimit"` // normal content reaching this many cumulative characters is declared healthy early, default 20
	Timeout      int    `yaml:"timeout"`      // probe timeout in seconds, default 5
}

func (g *ProbeGroup) Enabled() bool {
	return g != nil && g.Enable
}

// WatchdogGroup watchdog config; Enable true means enabled
type WatchdogGroup struct {
	Enable   bool    `yaml:"enable"`   // whether enabled
	Interval int     `yaml:"interval"` // sampling interval in seconds, default 2
	MaxRate  float64 `yaml:"maxRate"`  // max generation speed (t/s); above it is declared unhealthy (output loop), default 300
	Times    int     `yaml:"times"`    // consecutive over-speed samples required to declare unhealthy, default 2
	Pause    int     `yaml:"pause"`    // seconds the watchdog fully pauses (no fetching) after a trigger or a /slots fetch failure, default 90
	Verbose  bool    `yaml:"verbose"`  // whether to log the measured speed on normal windows, default false
	// MinDraftRate minimum MTP draft acceptance ratio (timings.draft_n_accepted / timings.draft_n)
	// observed per chat completion; a completion below it for draftTimes in a row is declared
	// unhealthy and runs command. Sampled from every completion the proxy observes (not /slots).
	// 0 (default) disables this check
	MinDraftRate float64 `yaml:"minDraftRate"`
	// DraftTimes consecutive low draft-acceptance completions required to declare unhealthy, default 10
	DraftTimes int `yaml:"draftTimes"`
	// RepeatLimit consecutive identical tail runes in a streaming completion's generated
	// content that mark it a dead loop: when the over-speed streak is reached, a streaming
	// in-flight completion triggers only when its content is degenerate (a non-streaming
	// one, having no content to judge, triggers directly). Default 10
	RepeatLimit int `yaml:"repeatLimit"`
	// RepeatChars whitelist: only these characters' consecutive repetition counts as a dead
	// loop; empty (default) means any character
	RepeatChars string `yaml:"repeatChars"`
	// HardRepeat consecutive identical tail runes in a streaming completion's generated
	// content that trigger on their own, without any over-speed (a model can also loop at a
	// speed that never crosses maxRate). Default 100, a configured value <= 0 disables
	HardRepeat int    `yaml:"hardRepeat"`
	Command    string `yaml:"command"` // shell command run after declaring unhealthy
}

func (g *WatchdogGroup) Enabled() bool {
	return g != nil && g.Enable
}

// DebugGroup debug config; Enable true means enabled
type DebugGroup struct {
	Enable   bool   `yaml:"enable"`   // whether enabled
	Path     string `yaml:"path"`     // endpoint path, default "/debug/command"
	Command  string `yaml:"command"`  // shell command run on request
	SavePath string `yaml:"savePath"` // when debug is enabled, directory the inbound proxied requests are dumped to as plain text files named by the request time; empty disables saving
	// OutSavePath when debug is enabled, directory the outbound proxied requests (after the request
	// policy has rewritten it, when enabled; location-routed requests carry their group's custom
	// headers) are dumped to as plain text files named by the request time; empty disables saving
	OutSavePath string `yaml:"outSavePath"`
	// RespSavePath when debug is enabled, directory the backend responses are dumped to as JSON
	// files named by the response time (location-routed responses are dumped too):
	// non-streaming bodies are stored as the parsed JSON (or
	// base64-encoded when not valid JSON), streaming (SSE) chat completions are assembled into
	// the non-streaming structure (deltas merged into one message, usage/timings from the final
	// chunk); empty disables saving
	RespSavePath string `yaml:"respSavePath"`
}

func (g *DebugGroup) Enabled() bool {
	return g != nil && g.Enable
}

// ErrGuardGroup backend error guard config; Enable true means enabled. The
// supervisor taps every proxied /v1/chat/completions response (streaming and
// non-streaming) and looks for an OpenAI-style error object in the backend
// payload: a stream `data: {"error":{...}}` event or a non-stream JSON body
// `{"error":{...}}`. When the error message matches any configured pattern the
// command runs (e.g. a supervisorctl restart), so a backend fault that surfaces
// as an error payload instead of a hang or an output loop is also self-healed
type ErrGuardGroup struct {
	Enable bool `yaml:"enable"` // whether enabled
	// Patterns is the list of regular expressions (Go regexp) matched against the
	// backend error message. An empty list matches nothing (the guard never triggers)
	Patterns []string `yaml:"patterns"`
	// Command shell command run when an error message matches
	Command string `yaml:"command"`
	// Cooldown seconds during which the command is not re-run after a trigger, so
	// a burst of matching errors (many concurrent requests hitting the same backend
	// fault) runs the command once. Default 30, a value <= 0 disables the cooldown
	Cooldown int `yaml:"cooldown"`
}

func (g *ErrGuardGroup) Enabled() bool {
	return g != nil && g.Enable
}

// LazyGroup lazy lifecycle config; Enable true means enabled. The supervisor
// manages the backend lifecycle around traffic: a request that finds the backend
// down starts it asynchronously (the request itself is not blocked - it goes to
// the cloud fallback or a 502), and when no request has used the local backend for
// interval seconds the backend is stopped
type LazyGroup struct {
	Enable bool `yaml:"enable"` // whether enabled
	// Interval seconds of local idle before the backend is stopped, default 3600
	Interval int `yaml:"interval"`
	// StartCommand shell command that starts the backend, run asynchronously by the
	// first request that finds the backend down; the current request never waits for it
	StartCommand string `yaml:"startCommand"`
	// StopCommand shell command that stops the backend, run when the idle timeout is crossed
	StopCommand string `yaml:"stopCommand"`
	// SlotCache when true, the supervisor saves every backend slot's prompt cache
	// to a file (POST /slots/{id}?action=save) right before stopping the backend and
	// restores it (POST /slots/{id}?action=restore) right after a started backend is
	// ready; the slot list comes from GET /slots. The backend must be started with a
	// --slot-save-path directory for these endpoints
	SlotCache bool `yaml:"slotCache"`
	// CacheFile the prompt cache file name template, relative to the backend's
	// --slot-save-path directory: {id} is replaced with the slot id, so every slot's
	// cache lives in its own file; empty (default) means "slot_{id}.bin"
	CacheFile string `yaml:"cacheFile"`
	// Sync when true (default) the request that finds the backend down waits
	// synchronously for the start to settle (start command, readiness, prompt
	// cache restore) and is then served locally; when false the start runs in the
	// background and the current request is not blocked (cloud fallback or 502).
	// A pointer so the "unset" (default true) and "explicit false" states are
	// distinguishable
	Sync *bool `yaml:"sync"`
	// ActiveDays restricts when the lazy lifecycle is active: a day-of-week spec
	// ("mon-sat", "1-6", "mon,wed,fri"; 0 and 7 are Sunday, 1 is Monday ... 6 is
	// Saturday). Empty (default) means active every day. On an inactive day the
	// request-driven start is skipped (the idle stop keeps working)
	ActiveDays string `yaml:"activeDays"`
	// activeDays is the parsed ActiveDays (set by LoadConfig); nil means every day
	activeDays *schedule.Schedule
}

func (g *LazyGroup) Enabled() bool {
	return g != nil && g.Enable
}

// SyncEnabled reports whether the request that triggers a start waits for the
// backend to be ready (lazy.sync, default true; only an explicit false makes
// the start asynchronous)
func (g *LazyGroup) SyncEnabled() bool {
	if g == nil || g.Sync == nil {
		return true
	}
	return *g.Sync
}

// CacheFileName returns the group's effective prompt cache file name template
// (default "slot_{id}.bin")
func (g *LazyGroup) CacheFileName() string {
	if g != nil && g.CacheFile != "" {
		return g.CacheFile
	}
	return "slot_{id}.bin"
}

// ActiveDaysSchedule returns the group's parsed active-days schedule (nil =
// active every day); it is set by LoadConfig
func (g *LazyGroup) ActiveDaysSchedule() *schedule.Schedule {
	if g == nil {
		return nil
	}
	return g.activeDays
}

// StartupSchedule returns the parsed startupCommandActiveDays schedule (nil =
// runs every day); it is set by LoadConfig
func StartupSchedule(cfg Config) *schedule.Schedule {
	return cfg.startupDays
}

// EffectiveCooldown returns the error guard's effective cooldown: the configured
// seconds, the default 30s when unset (0), and 0 (disabled) when set negative
func (g *ErrGuardGroup) EffectiveCooldown() time.Duration {
	if g == nil {
		return 0
	}
	switch {
	case g.Cooldown < 0:
		return 0 // explicitly disabled
	case g.Cooldown > 0:
		return time.Duration(g.Cooldown) * time.Second
	}
	return 30 * time.Second
}

// RequestGroup request policy config; Enable true means enabled, each sub-feature
// is independently switchable within the group
type RequestGroup struct {
	Enable bool `yaml:"enable"` // whether enabled
	// PrefixCache normalizes /v1/chat/completions request bodies so that semantically
	// identical requests produce identical bytes, maximizing the backend prefix cache hit rate
	PrefixCache bool `yaml:"prefixCache"`
	// VirtualKeys is the list of virtual API keys; when non-empty the supervisor
	// requires clients to present one of them (OpenAI format, "Authorization: Bearer <key>")
	// and re-signs the outbound request with the global apiKey. The virtual keys never
	// reach the backend
	VirtualKeys []string `yaml:"virtualKeys"`
}

// Enabled reports whether the request policy is enabled (independent of the sub-features)
func (g *RequestGroup) Enabled() bool {
	return g != nil && g.Enable
}

// AnthropicGroup Anthropic protocol support config; Enable true means the
// supervisor accepts the Anthropic Messages API at POST /v1/messages: requests
// are translated to the OpenAI chat completion protocol at the outer edge and
// proxied to the supervisor itself, so the full OpenAI pipeline (auth, request
// policy, usage injection, observation, watchdog) runs unmodified internally
type AnthropicGroup struct {
	Enable bool `yaml:"enable"` // whether enabled
	// ModelMap optional client model name -> backend model name remapping;
	// unmapped names pass through to the backend unchanged
	ModelMap map[string]string `yaml:"modelMap"`
}

func (g *AnthropicGroup) Enabled() bool {
	return g != nil && g.Enable
}

// ThinkingRule is one thinking-level rewrite rule: when the backend's model
// path (the model_path field of GET /props) matches Model (a Go regular
// expression), the request's thinking-level field is rewritten: when the
// field's value is a key of Mapping, the value is replaced with the mapped
// value; a request without the field or with a value outside Mapping passes
// through untouched
type ThinkingRule struct {
	// Model regular expression matched against the backend's model_path;
	// the first matching rule wins
	Model string `yaml:"model"`
	// Field the request field carrying the thinking level, default
	// "reasoning_effort" (a dotted path is allowed, e.g.
	// "chat_template_kwargs.thinking")
	Field string `yaml:"field"`
	// Mapping the original thinking level value -> the value written to the
	// request when the rule matches (the YAML value keeps its JSON type:
	// string, number or boolean)
	Mapping map[string]any `yaml:"mapping"`
}

// ThinkingGroup thinking-level rewrite config; Enable true means enabled. The
// supervisor preloads the backend's model (GET /props model_path) at startup
// and re-checks it after the model cache TTL expires (the model changes
// across backend restarts):
// per outbound /v1/chat/completions request, the first rule whose model
// regular expression matches the backend model_path applies its mapping to the
// request's thinking-level field
type ThinkingGroup struct {
	Enable bool `yaml:"enable"`
	// TTL how long the fetched backend model path (GET /props model_path) is
	// cached before a re-fetch, in seconds; default 3600
	TTL   int            `yaml:"ttl"`
	Rules []ThinkingRule `yaml:"rules"`
}

func (g *ThinkingGroup) Enabled() bool {
	return g != nil && g.Enable
}

// ThinkingTTL returns the thinking group's model cache TTL (default 1h)
func ThinkingTTL(cfg Config) time.Duration {
	if cfg.Thinking != nil && cfg.Thinking.TTL > 0 {
		return time.Duration(cfg.Thinking.TTL) * time.Second
	}
	return time.Hour
}

// CloudGroup cloud routing config; Enable true (and BaseURL and APIKey set)
// means enabled. When the estimated size of a /v1/chat/completions request
// exceeds the local model's context window, that request is routed to the
// configured OpenAI-compatible cloud endpoint instead of the local backend
type CloudGroup struct {
	Enable bool `yaml:"enable"` // whether enabled
	// BaseURL the cloud endpoint base URL, e.g. https://api.deepseek.com (no trailing slash)
	BaseURL string `yaml:"baseUrl"`
	// APIKey the cloud API key, sent to the cloud as Bearer <key>; client keys
	// (virtual or real) never reach the cloud
	APIKey string `yaml:"apiKey"`
	// Model the model name rewritten into the request when it is routed to the
	// cloud; empty passes the client's model name through unchanged
	Model string `yaml:"model"`
	// LocalMaxTokens the local context window in tokens; 0 (default) means
	// auto-detect it from the backend (GET /props n_ctx, otherwise: the n_ctx=
	// suffix of the model ids from GET /v1/models)
	LocalMaxTokens int `yaml:"localMaxTokens"`
	// Threshold the request is routed to the cloud when its estimated token
	// size exceeds n_ctx * threshold; default 0.9 (a 10% headroom)
	Threshold float64 `yaml:"threshold"`
	// OutputReserve the output tokens reserved for the decision when the client
	// did not set max_tokens; the decision uses max(max_tokens, this). Default 1024
	OutputReserve int `yaml:"outputReserve"`
	// EstimateMargin the factor the prompt size estimate is multiplied by before
	// the routing decision (the estimate is a lower bound: image parts and the
	// chat template's rendering are only approximated, and some templates render
	// the tools definitions repeatedly). Default 1 (no allowance)
	EstimateMargin float64 `yaml:"estimateMargin"`
	// MaxConcurrency caps how many requests may be in flight to the cloud at
	// once; further requests wait for a slot (or for their client to disconnect).
	// 0 (default) means unlimited
	MaxConcurrency int `yaml:"maxConcurrency"`
	// Fallback whether a request is routed to the cloud when the local backend
	// is down (as reported by the backend health probe), skipping the
	// size-based decision. Default true (unset); set false to keep sending the
	// request to the dead local backend (a 502) instead. A pointer so the
	// "unset" (default true) and "explicit false" states are distinguishable
	Fallback *bool `yaml:"fallback"`
	// Tokenizer the source of the prompt token count: "tiktoken" (default)
	// counts the text locally with the OpenAI-compatible BPE encoding of
	// TiktokenModel, without any backend round-trip (the decision works while
	// the backend is down; the count is approximate - the local model uses
	// its own tokenizer - which EstimateMargin should cover); "backend"
	// counts it with the local backend's own tokenizer (POST /tokenize,
	// exact: what the local model would actually encode)
	Tokenizer string `yaml:"tokenizer"`
	// TiktokenModel the model name whose tiktoken encoding is used when
	// Tokenizer is "tiktoken"; any name tiktoken knows (e.g. "gpt-4o") selects
	// its encoding, an empty or unknown name uses cl100k_base
	TiktokenModel string `yaml:"tiktokenModel"`
	// ParamOverrides the model parameter override config applied to the requests
	// routed to the cloud, grouped in one object: the independent NonThinking
	// and Thinking sets, and the ThinkingField that picks between them
	ParamOverrides *CloudParamOverrides `yaml:"paramOverrides"`
}

// CloudParamOverrides cloud model-parameter override config: one object
// grouping the two independent override sets and the thinking-mode switch
type CloudParamOverrides struct {
	// NonThinking request fields written into the body routed to the cloud when
	// the request is NOT in thinking mode (set when absent, replaced when
	// present; a dotted path like "response_format.type" is allowed; the
	// special value "-" deletes the field instead). The YAML value keeps its
	// JSON type (string, number, boolean, object). Applied after the sanitize
	// step, so an override also wins over a stripped llama.cpp-only field
	NonThinking map[string]any `yaml:"nonThinking"`
	// Thinking request fields written into the body routed to the cloud when
	// the request IS in thinking mode (see ThinkingField): the same semantics
	// (a "-" deletes a field the client set). Independent of NonThinking: the
	// two sets are never combined, only the one matching the request's mode is
	// applied
	Thinking map[string]any `yaml:"thinking"`
	// ThinkingField the request field that signals thinking mode (a dotted path
	// like "chat_template_kwargs.thinking" is allowed); default
	// "reasoning_effort". A request is in thinking mode when the field is
	// present and enabled: true, a non-zero number, a string other than
	// ""/"none"/"off"/"disabled"/"false"/"no", a non-empty object/array
	// ({"type":"enabled"} included), or {"enabled": true}
	ThinkingField string `yaml:"thinkingField"`
}

// ThinkingFieldName returns the effective field that signals thinking mode
// (default "reasoning_effort"); safe on a nil receiver
func (o *CloudParamOverrides) ThinkingFieldName() string {
	if o != nil && o.ThinkingField != "" {
		return o.ThinkingField
	}
	return "reasoning_effort"
}

func (g *CloudGroup) Enabled() bool {
	return g != nil && g.Enable && g.BaseURL != "" && g.APIKey != ""
}

// CloudThreshold returns the cloud group's effective threshold (default 0.9)
func CloudThreshold(cfg Config) float64 {
	if cfg.Cloud != nil && cfg.Cloud.Threshold > 0 && cfg.Cloud.Threshold <= 1 {
		return cfg.Cloud.Threshold
	}
	return 0.9
}

// CloudOutputReserve returns the cloud group's effective output reserve in tokens (default 1024)
func CloudOutputReserve(cfg Config) int {
	if cfg.Cloud != nil && cfg.Cloud.OutputReserve > 0 {
		return cfg.Cloud.OutputReserve
	}
	return 1024
}

// CloudEstimateMargin returns the cloud group's effective estimate margin (default 1)
func CloudEstimateMargin(cfg Config) float64 {
	if cfg.Cloud != nil && cfg.Cloud.EstimateMargin > 0 {
		return cfg.Cloud.EstimateMargin
	}
	return 1
}

// CloudThinkingField returns the request field that signals thinking mode for
// the cloud overrides (cloud.paramOverrides.thinkingField, default
// "reasoning_effort")
func CloudThinkingField(cfg Config) string {
	var o *CloudParamOverrides
	if cfg.Cloud != nil {
		o = cfg.Cloud.ParamOverrides
	}
	return o.ThinkingFieldName()
}

// LocationRule is one location routing rule: requests whose path starts with
// any of Paths (longest prefix wins across all rules) are proxied to Backend,
// and the group's custom Headers are set on every outbound request (they
// override whatever the client sent under the same header name)
type LocationRule struct {
	// Paths the path prefixes routed to this backend (e.g. "/v1/embeddings");
	// every prefix in the rule shares the backend and headers
	Paths []string `yaml:"paths"`
	// Backend the target base URL, e.g. http://127.0.0.1:8082; the request
	// path is forwarded unchanged
	Backend string `yaml:"backend"`
	// Headers the custom header values sent to the backend on every request of
	// this group (header name -> value); the names are fully customizable
	// (Authorization, X-Api-Key, ...) and replace the client's values
	Headers map[string]string `yaml:"headers"`
}

// LocationsGroup location routing config; Enable true (and at least one rule)
// means enabled. Requests matching a rule's path prefixes bypass the whole
// local pipeline (auth, request policy, cloud routing, idle trackers) and are
// proxied straight to the rule's dedicated backend with the group's custom
// headers applied
type LocationsGroup struct {
	Enable bool           `yaml:"enable"` // whether enabled
	Rules  []LocationRule `yaml:"rules"`
}

func (g *LocationsGroup) Enabled() bool {
	return g != nil && g.Enable
}

// StatsGroup stats policy config; Enable true (and SavePath non-empty) means enabled
type StatsGroup struct {
	Enable     bool   `yaml:"enable"`     // whether enabled
	SavePath   string `yaml:"savePath"`   // directory the per-day stats JSON files (YYYY-MM-DD.json) are saved to; empty disables the policy
	RetainDays int    `yaml:"retainDays"` // how many days of stats files are kept (older ones are deleted), default 7
	// StartCommand shell command that starts the backend, run from the /stats page's
	// start button; empty hides the button
	StartCommand string `yaml:"startCommand"`
	// StopCommand shell command that stops the backend, run from the /stats page's
	// stop button; empty hides the button
	StopCommand string `yaml:"stopCommand"`
}

func (g *StatsGroup) Enabled() bool {
	return g != nil && g.Enable && g.SavePath != ""
}

type Config struct {
	Host string `yaml:"host"`
	Port int    `yaml:"port"`
	// Network the listener's network address family: "tcp" (default, both
	// stacks), "tcp4" (IPv4 only) or "tcp6" (IPv6 only)
	Network string `yaml:"network"`
	Backend string `yaml:"backend"`
	// HealthInterval seconds between liveness polls of the backend's TCP port.
	// The state drives the /stats page's start/stop buttons and, when the cloud
	// fallback is enabled, the routing decision. Default 120
	HealthInterval int    `yaml:"healthInterval"`
	ApiKey         string `yaml:"apiKey"` // global backend API key, sent as Bearer <key> on probe and /slots sampling requests; not used by normal proxying
	StartupCommand string `yaml:"startupCommand"`
	// StartupCommandActiveDays restricts when startupCommand runs: a day-of-week
	// spec ("mon-sat", "1-6", "mon,wed,fri"; 0 and 7 are Sunday, 1 is Monday ...
	// 6 is Saturday). Empty (default) means it runs every day
	StartupCommandActiveDays string `yaml:"startupCommandActiveDays"`
	// startupDays is the parsed StartupCommandActiveDays (set by LoadConfig)
	startupDays *schedule.Schedule
	Restart     *RestartGroup   `yaml:"restart"`
	Probe       *ProbeGroup     `yaml:"probe"`
	Watchdog    *WatchdogGroup  `yaml:"watchdog"`
	Request     *RequestGroup   `yaml:"request"`
	Thinking    *ThinkingGroup  `yaml:"thinking"`
	Cloud       *CloudGroup     `yaml:"cloud"`
	Anthropic   *AnthropicGroup `yaml:"anthropic"`
	Locations   *LocationsGroup `yaml:"locations"`
	Stats       *StatsGroup     `yaml:"stats"`
	Debug       *DebugGroup     `yaml:"debug"`
	ErrGuard    *ErrGuardGroup  `yaml:"errguard"`
	Lazy        *LazyGroup      `yaml:"lazy"`
}

// RestartInterval returns the restart group's idle threshold (configured in seconds)
func RestartInterval(cfg Config) time.Duration {
	if cfg.Restart.Enabled() && cfg.Restart.Interval > 0 {
		return time.Duration(cfg.Restart.Interval) * time.Second
	}
	return defaultInterval
}

// StatsRetainDays returns the stats group's retention in days (default 7)
func StatsRetainDays(cfg Config) int {
	if cfg.Stats.Enabled() && cfg.Stats.RetainDays > 0 {
		return cfg.Stats.RetainDays
	}
	return 7
}

// NetworkOf returns the listener's effective network address family
// (default "tcp"; case-insensitive)
func NetworkOf(cfg Config) string {
	switch strings.ToLower(cfg.Network) {
	case "tcp4", "tcp6":
		return strings.ToLower(cfg.Network)
	}
	return "tcp"
}

// HealthInterval returns the backend health poll interval (default 120s)
func HealthInterval(cfg Config) time.Duration {
	if cfg.HealthInterval > 0 {
		return time.Duration(cfg.HealthInterval) * time.Second
	}
	return 120 * time.Second
}

// CloudFallback reports whether requests are routed to the cloud when the local
// backend is down (cloud.fallback, default true; only an explicit false disables it)
func CloudFallback(cfg Config) bool {
	if cfg.Cloud == nil || cfg.Cloud.Fallback == nil {
		return true
	}
	return *cfg.Cloud.Fallback
}

// LazyInterval returns the lazy group's idle-stop threshold (configured in seconds, default 3600)
func LazyInterval(cfg Config) time.Duration {
	if cfg.Lazy.Enabled() && cfg.Lazy.Interval > 0 {
		return time.Duration(cfg.Lazy.Interval) * time.Second
	}
	return time.Hour
}

// ProbeInterval returns the probe group's idle threshold (configured in seconds)
func ProbeInterval(cfg Config) time.Duration {
	if cfg.Probe.Enabled() && cfg.Probe.Interval > 0 {
		return time.Duration(cfg.Probe.Interval) * time.Second
	}
	return defaultInterval
}

func LoadConfig(path string) (Config, error) {
	var cfg Config
	data, err := os.ReadFile(path)
	if err != nil {
		return cfg, fmt.Errorf("read config: %w", err)
	}
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return cfg, fmt.Errorf("parse config: %w", err)
	}
	if cfg.Backend == "" {
		return cfg, fmt.Errorf("config missing backend")
	}
	switch strings.ToLower(cfg.Network) {
	case "", "tcp", "tcp4", "tcp6":
	default:
		return cfg, fmt.Errorf("network %q: must be \"tcp\", \"tcp4\" or \"tcp6\"", cfg.Network)
	}
	if cfg.Cloud != nil {
		if cfg.Cloud.Enable {
			if cfg.Cloud.BaseURL == "" || cfg.Cloud.APIKey == "" {
				return cfg, fmt.Errorf("cloud enabled but baseUrl/apiKey missing")
			}
			u, err := url.Parse(cfg.Cloud.BaseURL)
			if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
				return cfg, fmt.Errorf("cloud baseUrl %q is not a valid http(s) URL", cfg.Cloud.BaseURL)
			}
		}
		// the numeric fields are validated even when the cloud is disabled: a
		// typo would otherwise be silently replaced by the default value
		if cfg.Cloud.Threshold < 0 || cfg.Cloud.Threshold > 1 {
			return cfg, fmt.Errorf("cloud threshold %v: must be in (0,1]", cfg.Cloud.Threshold)
		}
		if cfg.Cloud.OutputReserve < 0 {
			return cfg, fmt.Errorf("cloud outputReserve %d: must not be negative", cfg.Cloud.OutputReserve)
		}
		if cfg.Cloud.EstimateMargin < 0 {
			return cfg, fmt.Errorf("cloud estimateMargin %v: must not be negative", cfg.Cloud.EstimateMargin)
		}
		if cfg.Cloud.MaxConcurrency < 0 {
			return cfg, fmt.Errorf("cloud maxConcurrency %d: must not be negative", cfg.Cloud.MaxConcurrency)
		}
		switch strings.ToLower(cfg.Cloud.Tokenizer) {
		case "", "backend", "tiktoken":
		default:
			return cfg, fmt.Errorf("cloud tokenizer %q: must be \"backend\" or \"tiktoken\"", cfg.Cloud.Tokenizer)
		}
		if po := cfg.Cloud.ParamOverrides; po != nil {
			for k := range po.NonThinking {
				if strings.TrimSpace(k) == "" {
					return cfg, fmt.Errorf("cloud paramOverrides.nonThinking: empty field name")
				}
			}
			for k := range po.Thinking {
				if strings.TrimSpace(k) == "" {
					return cfg, fmt.Errorf("cloud paramOverrides.thinking: empty field name")
				}
			}
		}
	}
	sched, err := schedule.Parse(cfg.StartupCommandActiveDays)
	if err != nil {
		return cfg, err
	}
	cfg.startupDays = sched
	if cfg.Lazy != nil && cfg.Lazy.ActiveDays != "" {
		sched, err := schedule.Parse(cfg.Lazy.ActiveDays)
		if err != nil {
			return cfg, err
		}
		cfg.Lazy.activeDays = sched
	}
	if cfg.Thinking != nil && cfg.Thinking.TTL < 0 {
		return cfg, fmt.Errorf("thinking ttl %d: must not be negative", cfg.Thinking.TTL)
	}
	if cfg.Thinking != nil && cfg.Thinking.Enable {
		if len(cfg.Thinking.Rules) == 0 {
			return cfg, fmt.Errorf("thinking enabled but no rules configured")
		}
		for i := range cfg.Thinking.Rules {
			r := &cfg.Thinking.Rules[i]
			if r.Model == "" {
				return cfg, fmt.Errorf("thinking rules[%d].model missing", i)
			}
			if _, err := regexp.Compile(r.Model); err != nil {
				return cfg, fmt.Errorf("thinking rules[%d].model %q: %w", i, r.Model, err)
			}
			if len(r.Mapping) == 0 {
				return cfg, fmt.Errorf("thinking rules[%d].mapping empty", i)
			}
		}
	}
	if cfg.Locations != nil && cfg.Locations.Enable {
		if len(cfg.Locations.Rules) == 0 {
			return cfg, fmt.Errorf("locations enabled but no rules configured")
		}
		for i := range cfg.Locations.Rules {
			r := &cfg.Locations.Rules[i]
			if len(r.Paths) == 0 {
				return cfg, fmt.Errorf("locations rules[%d].paths missing", i)
			}
			for _, p := range r.Paths {
				if !strings.HasPrefix(p, "/") {
					return cfg, fmt.Errorf("locations rules[%d].paths %q: must start with \"/\"", i, p)
				}
			}
			u, err := url.Parse(r.Backend)
			if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
				return cfg, fmt.Errorf("locations rules[%d].backend %q is not a valid http(s) URL", i, r.Backend)
			}
		}
	}
	if cfg.Lazy != nil && cfg.Lazy.Enable {
		if cfg.Lazy.StartCommand == "" || cfg.Lazy.StopCommand == "" {
			return cfg, fmt.Errorf("lazy enabled but startCommand/stopCommand missing")
		}
		if cfg.Lazy.Interval < 0 {
			return cfg, fmt.Errorf("lazy interval %d: must not be negative", cfg.Lazy.Interval)
		}
		if cfg.Lazy.SlotCache && cfg.Lazy.CacheFile != "" && !strings.Contains(cfg.Lazy.CacheFile, "{id}") {
			return cfg, fmt.Errorf("lazy cacheFile %q: must contain the {id} slot template", cfg.Lazy.CacheFile)
		}
	}
	return cfg, nil
}

func SecretMask(s string) string {
	if s == "" {
		return "(empty)"
	}
	if len(s) <= 4 {
		return "****"
	}
	return "****" + s[len(s)-4:]
}
