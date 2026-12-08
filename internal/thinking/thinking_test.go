package thinking

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Arvinlabs/llama-supervisor/internal/config"
)

// propsServer serves GET /props with the given body, requiring the Bearer key
func propsServer(t *testing.T, body, key string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/props" {
			http.NotFound(w, r)
			return
		}
		if key != "" && r.Header.Get("Authorization") != "Bearer "+key {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return srv
}

func newPolicy(t *testing.T, backend, apiKey string, rules []config.ThinkingRule) *Policy {
	t.Helper()
	p, err := New(backend, apiKey, time.Hour, rules)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return p
}

// rewriteRequest builds a JSON POST /v1/chat/completions request and runs
// Rewrite on it, returning the resulting body
func rewriteRequest(t *testing.T, p *Policy, body string) string {
	t.Helper()
	r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	p.Rewrite(r)
	out, err := io.ReadAll(r.Body)
	if err != nil {
		t.Fatalf("read rewritten body: %v", err)
	}
	return string(out)
}

const qwenProps = `{"model_alias":"test-local","model_path":"/data/models/test-model.gguf"}`

func TestRewriteMapsLevel(t *testing.T) {
	srv := propsServer(t, qwenProps, "")
	p := newPolicy(t, srv.URL, "", []config.ThinkingRule{{
		Model:   `test-model`,
		Field:   "reasoning_effort",
		Mapping: map[string]any{"high": "max", "low": "minimal"},
	}})
	got := rewriteRequest(t, p, `{"model":"default","reasoning_effort":"high","messages":[]}`)
	if !strings.Contains(got, `"reasoning_effort":"max"`) {
		t.Fatalf("body = %s; want reasoning_effort rewritten to \"max\"", got)
	}
}

func TestRewriteKeepsUnmappedLevel(t *testing.T) {
	srv := propsServer(t, qwenProps, "")
	p := newPolicy(t, srv.URL, "", []config.ThinkingRule{{
		Model:   `test-model`,
		Mapping: map[string]any{"high": "max"},
	}})
	body := `{"reasoning_effort":"medium"}`
	if got := rewriteRequest(t, p, body); got != body {
		t.Fatalf("body = %s; want it untouched (level not in the mapping)", got)
	}
}

func TestRewriteKeepsRequestWithoutField(t *testing.T) {
	srv := propsServer(t, qwenProps, "")
	p := newPolicy(t, srv.URL, "", []config.ThinkingRule{{
		Model:   `test-model`,
		Mapping: map[string]any{"high": "max"},
	}})
	body := `{"model":"default"}`
	if got := rewriteRequest(t, p, body); got != body {
		t.Fatalf("body = %s; want it untouched (no thinking field)", got)
	}
}

func TestRewriteModelMismatchKeepsBody(t *testing.T) {
	srv := propsServer(t, qwenProps, "")
	p := newPolicy(t, srv.URL, "", []config.ThinkingRule{{
		Model:   `deepseek`,
		Mapping: map[string]any{"high": "max"},
	}})
	body := `{"reasoning_effort":"high"}`
	if got := rewriteRequest(t, p, body); got != body {
		t.Fatalf("body = %s; want it untouched (model does not match)", got)
	}
}

func TestRewriteNonChatPassesThrough(t *testing.T) {
	srv := propsServer(t, qwenProps, "")
	p := newPolicy(t, srv.URL, "", []config.ThinkingRule{{
		Model:   `test-model`,
		Mapping: map[string]any{"high": "max"},
	}})
	r := httptest.NewRequest(http.MethodGet, "/health", nil)
	p.Rewrite(r) // must not touch the request at all
	if r.Body != nil {
		b, _ := io.ReadAll(r.Body)
		if len(b) != 0 {
			t.Fatalf("non-chat request body changed: %s", b)
		}
	}
}

func TestRewriteUsesApiKeyOnProps(t *testing.T) {
	srv := propsServer(t, qwenProps, "test-backend-key")
	p := newPolicy(t, srv.URL, "test-backend-key", []config.ThinkingRule{{
		Model:   `test-model`,
		Mapping: map[string]any{"low": "minimal"},
	}})
	got := rewriteRequest(t, p, `{"reasoning_effort":"low"}`)
	if !strings.Contains(got, `"reasoning_effort":"minimal"`) {
		t.Fatalf("body = %s; want the key-protected props fetched and the level rewritten", got)
	}
}

func TestRewriteSkippedWhenModelUnknown(t *testing.T) {
	// an unreachable backend: the request passes through untouched
	p := newPolicy(t, "http://127.0.0.1:1", "", []config.ThinkingRule{{
		Model:   `test-model`,
		Mapping: map[string]any{"high": "max"},
	}})
	body := `{"reasoning_effort":"high"}`
	if got := rewriteRequest(t, p, body); got != body {
		t.Fatalf("body = %s; want it untouched (backend model unknown)", got)
	}
}

func TestRewriteNestedFieldAndTypedMapping(t *testing.T) {
	srv := propsServer(t, qwenProps, "")
	p := newPolicy(t, srv.URL, "", []config.ThinkingRule{{
		Model: `test-model`,
		Field: "chat_template_kwargs.thinking",
		Mapping: map[string]any{
			"high":   true,
			"medium": false,
		},
	}})
	got := rewriteRequest(t, p, `{"chat_template_kwargs":{"thinking":"high"}}`)
	if !strings.Contains(got, `"chat_template_kwargs":{"thinking":true}`) {
		t.Fatalf("body = %s; want the nested field rewritten to true", got)
	}
}

func TestModelPathLazyFetchedOnceAndCached(t *testing.T) {
	var fetches int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fetches++
		_, _ = w.Write([]byte(qwenProps))
	}))
	defer srv.Close()
	p := newPolicy(t, srv.URL, "", nil)
	if fetches != 0 {
		t.Fatalf("props fetches = %d before any request, want 0 (lazy)", fetches)
	}
	// the first request lazy-fetches; every request within the TTL is served from the cache
	for i := 0; i < 3; i++ {
		model, ok := p.ModelPath(context.Background())
		if !ok || model != "/data/models/test-model.gguf" {
			t.Fatalf("ModelPath = %q, %v; want the props model path", model, ok)
		}
	}
	if fetches != 1 {
		t.Fatalf("props fetches = %d, want 1 (TTL cache)", fetches)
	}
}

func TestModelPathStaleOnFailure(t *testing.T) {
	var down bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if down {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_, _ = w.Write([]byte(qwenProps))
	}))
	defer srv.Close()
	p := newPolicy(t, srv.URL, "", nil)
	if _, ok := p.ModelPath(context.Background()); !ok {
		t.Fatal("first ModelPath must succeed")
	}
	down = true
	p.mu.Lock()
	p.expires = p.expires.Add(-time.Second) // force the re-fetch
	p.mu.Unlock()
	model, ok := p.ModelPath(context.Background())
	if !ok || model != "/data/models/test-model.gguf" {
		t.Fatalf("ModelPath = %q, %v; want the stale cached model path", model, ok)
	}
}

func TestFailedFetchLeavesRequestUntouchedAndNextRetries(t *testing.T) {
	var up bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !up {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_, _ = w.Write([]byte(qwenProps))
	}))
	defer srv.Close()
	p := newPolicy(t, srv.URL, "", []config.ThinkingRule{{
		Model:   `test-model`,
		Mapping: map[string]any{"high": "max"},
	}})
	// the backend is down: the request passes through untouched
	body := `{"reasoning_effort":"high"}`
	if got := rewriteRequest(t, p, body); got != body {
		t.Fatalf("body = %s; want it untouched (props fetch failed)", got)
	}
	// the backend comes back: the next request retries the fetch and rewrites
	up = true
	got := rewriteRequest(t, p, body)
	if !strings.Contains(got, `"reasoning_effort":"max"`) {
		t.Fatalf("body = %s; want the retry to fetch the model and rewrite the level", got)
	}
}

func TestNewRejectsBadRegexp(t *testing.T) {
	if _, err := New("http://127.0.0.1:1", "", time.Hour, []config.ThinkingRule{{Model: "([", Mapping: map[string]any{"a": "b"}}}); err == nil {
		t.Fatal("New with an invalid model regexp must fail")
	}
}
