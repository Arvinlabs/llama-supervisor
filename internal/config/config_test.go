package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// writeConfig writes a config file into a temp dir and loads it
func loadTempConfig(t *testing.T, body string) (Config, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return LoadConfig(path)
}

// the cloud numeric fields are validated: an out-of-range value must be an error
// instead of being silently replaced by the default
func TestLoadConfigValidatesCloudFields(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{"threshold above 1", "backend: http://127.0.0.1:8080\ncloud:\n  threshold: 1.5\n"},
		{"negative threshold", "backend: http://127.0.0.1:8080\ncloud:\n  threshold: -0.1\n"},
		{"negative outputReserve", "backend: http://127.0.0.1:8080\ncloud:\n  outputReserve: -1\n"},
		{"negative maxConcurrency", "backend: http://127.0.0.1:8080\ncloud:\n  maxConcurrency: -2\n"},
		{"negative estimateMargin", "backend: http://127.0.0.1:8080\ncloud:\n  estimateMargin: -1.5\n"},
		{"missing apiKey", "backend: http://127.0.0.1:8080\ncloud:\n  enable: true\n  baseUrl: https://api.deepseek.com\n"},
		{"bad baseUrl", "backend: http://127.0.0.1:8080\ncloud:\n  enable: true\n  baseUrl: api.deepseek.com\n  apiKey: sk-x\n"},
		{"unknown tokenizer", "backend: http://127.0.0.1:8080\ncloud:\n  tokenizer: heuristics\n"},
		{"empty overrides nonThinking key", "backend: http://127.0.0.1:8080\ncloud:\n  paramOverrides:\n    nonThinking:\n      \"\": 1\n"},
		{"empty overrides thinking key", "backend: http://127.0.0.1:8080\ncloud:\n  paramOverrides:\n    thinking:\n      \"\": 1\n"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if _, err := loadTempConfig(t, c.body); err == nil {
				t.Fatalf("config must be rejected:\n%s", c.body)
			}
		})
	}
}

// the documented cloud values load, and the effective helpers normalize them
func TestLoadConfigAcceptsCloudFields(t *testing.T) {
	cfg, err := loadTempConfig(t, `backend: http://127.0.0.1:8080
cloud:
  enable: true
  baseUrl: "https://api.deepseek.com"
  apiKey: "sk-x"
  model: "deepseek-chat"
  localMaxTokens: 8192
  threshold: 0.9
  outputReserve: 1024
  estimateMargin: 1.15
  maxConcurrency: 8
  tokenizer: "tiktoken"
  tiktokenModel: "gpt-4o"
  paramOverrides:
    nonThinking:
      temperature: 1.0
      response_format:
        type: json_object
    thinking:
      temperature: 0.6
    thinkingField: "chat_template_kwargs.thinking"
`)
	if err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
	if !cfg.Cloud.Enabled() {
		t.Fatal("cloud must be enabled")
	}
	if got := cfg.Cloud.MaxConcurrency; got != 8 {
		t.Fatalf("maxConcurrency = %d", got)
	}
	if got := cfg.Cloud.Tokenizer; got != "tiktoken" {
		t.Fatalf("tokenizer = %q, want the configured tiktoken", got)
	}
	if got := CloudEstimateMargin(cfg); got != 1.15 {
		t.Fatalf("estimateMargin = %v, want the configured 1.15", got)
	}
	if cfg.Cloud.ParamOverrides == nil {
		t.Fatal("paramOverrides missing")
	}
	if got := cfg.Cloud.ParamOverrides.NonThinking["temperature"]; got != 1.0 {
		t.Fatalf("paramOverrides.nonThinking temperature = %v, want 1.0", got)
	}
	if got := cfg.Cloud.ParamOverrides.NonThinking["response_format"]; got == nil {
		t.Fatal("paramOverrides.nonThinking response_format missing (a nested object must keep its type)")
	}
	if got := cfg.Cloud.ParamOverrides.Thinking["temperature"]; got != 0.6 {
		t.Fatalf("paramOverrides.thinking temperature = %v, want 0.6", got)
	}
	if got := CloudThinkingField(cfg); got != "chat_template_kwargs.thinking" {
		t.Fatalf("thinkingField = %q, want the configured path", got)
	}
	if got := CloudThinkingField(Config{}); got != "reasoning_effort" {
		t.Fatalf("default thinkingField = %q, want reasoning_effort", got)
	}
}

// the defaults are used when the optional cloud fields are absent
func TestCloudDefaults(t *testing.T) {
	cfg, err := loadTempConfig(t, `backend: http://127.0.0.1:8080
cloud:
  enable: true
  baseUrl: "https://api.deepseek.com"
  apiKey: "sk-x"
`)
	if err != nil {
		t.Fatal(err)
	}
	if got := CloudThreshold(cfg); got != 0.9 {
		t.Fatalf("threshold = %v, want 0.9", got)
	}
	if got := CloudOutputReserve(cfg); got != 1024 {
		t.Fatalf("outputReserve = %d, want 1024", got)
	}
	if got := CloudEstimateMargin(cfg); got != 1 {
		t.Fatalf("estimateMargin = %v, want 1 (default)", got)
	}
	if got := cfg.Cloud.Tokenizer; got != "" {
		t.Fatalf("tokenizer = %q, want empty (tiktoken by default)", got)
	}
}

// the listener network address family: the allowed values (case-insensitive)
// load and normalize through NetworkOf, an empty value defaults to "tcp", and
// an unknown value is rejected
func TestListenerNetwork(t *testing.T) {
	if got := NetworkOf(Config{}); got != "tcp" {
		t.Fatalf("default network = %q, want tcp", got)
	}
	for _, v := range []string{"tcp", "tcp4", "TCP6"} {
		cfg, err := loadTempConfig(t, "backend: http://127.0.0.1:8080\nnetwork: "+v+"\n")
		if err != nil {
			t.Fatalf("network %q rejected: %v", v, err)
		}
		want := v
		if v == "TCP6" {
			want = "tcp6"
		}
		if got := NetworkOf(cfg); got != want {
			t.Fatalf("network %q normalized to %q, want %q", v, got, want)
		}
	}
	for _, v := range []string{"udp", "ip6", "tcp7"} {
		if _, err := loadTempConfig(t, "backend: http://127.0.0.1:8080\nnetwork: "+v+"\n"); err == nil {
			t.Fatalf("network %q must be rejected", v)
		}
	}
}

// the backend health poll interval defaults to 120s (a configured value
// wins); the cloud down-fallback defaults to true
func TestHealthIntervalAndCloudFallbackDefaults(t *testing.T) {
	if got := HealthInterval(Config{}); got != 120*time.Second {
		t.Fatalf("default health interval = %s, want 120s", got)
	}
	cfg := Config{HealthInterval: 30}
	if got := HealthInterval(cfg); got != 30*time.Second {
		t.Fatalf("configured health interval = %s, want 30s", got)
	}
	if !CloudFallback(Config{}) {
		t.Fatal("cloud fallback must default to true")
	}
	if !CloudFallback(Config{Cloud: &CloudGroup{}}) {
		t.Fatal("cloud fallback must default to true with an unset field")
	}
	f := false
	if CloudFallback(Config{Cloud: &CloudGroup{Fallback: &f}}) {
		t.Fatal("an explicit fallback: false must disable the fallback")
	}
	tr := true
	if !CloudFallback(Config{Cloud: &CloudGroup{Fallback: &tr}}) {
		t.Fatal("an explicit fallback: true must keep the fallback")
	}
}
