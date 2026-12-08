// Package thinking rewrites the thinking level of chat completion requests
// per the backend model that is actually loaded. The backend's model path
// (GET /props, model_path) is fetched lazily on the first request and cached
// for propsTTL, so a backend restart with a different model is picked up; a
// failed fetch leaves the request untouched and the next request retries. Per
// outbound /v1/chat/completions request, the first rule whose model regular
// expression matches the backend model path applies its mapping to the
// request's thinking-level field (reasoning_effort by default): a value found
// in the mapping is replaced with the mapped value, a request without the
// field or with an unmapped value passes through untouched
package thinking

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"

	"github.com/Arvinlabs/llama-supervisor/internal/config"
	"github.com/Arvinlabs/llama-supervisor/internal/reqbody"
)

const (
	// completionsPath is the OpenAI-compatible chat completion endpoint: the
	// only path whose requests are rewritten
	completionsPath = "/v1/chat/completions"
	// defaultField is the request field rewritten when a rule does not set one
	defaultField = "reasoning_effort"
	// fetchTimeout bounds one GET /props round-trip
	fetchTimeout = 5 * time.Second
)

// Rule is one compiled thinking-level rewrite rule
type Rule struct {
	match   *regexp.Regexp // matched against the backend model_path
	field   string         // the request field carrying the thinking level
	mapping map[string]any // original level value -> the value written to the request
}

// Policy rewrites the thinking level of chat completion requests per the
// backend model loaded on the local backend
type Policy struct {
	backend  string
	apiKey   string // the global backend key: key-protected deployments require it on /props
	client   *http.Client
	rules    []Rule
	propsTTL time.Duration // how long the fetched model path stays fresh before a re-fetch

	mu        sync.Mutex
	modelPath string    // the last fetched backend model path
	expires   time.Time // when the cached model path goes stale

	warnThrottle atomic.Int64 // seconds of the last "model unknown" warning (rate limit)
}

// New builds the policy from the thinking config group's rules; ttl is how
// long the fetched model path is cached before a re-fetch. It reports an
// error on the first rule with an invalid model regular expression
func New(backend, apiKey string, ttl time.Duration, rules []config.ThinkingRule) (*Policy, error) {
	p := &Policy{
		backend:  backend,
		apiKey:   apiKey,
		client:   &http.Client{Timeout: fetchTimeout},
		propsTTL: ttl,
	}
	for i, r := range rules {
		match, err := regexp.Compile(r.Model)
		if err != nil {
			return nil, fmt.Errorf("rules[%d].model %q: %w", i, r.Model, err)
		}
		field := r.Field
		if field == "" {
			field = defaultField
		}
		p.rules = append(p.rules, Rule{match: match, field: field, mapping: r.Mapping})
	}
	return p, nil
}

// Rewrite rewrites the thinking-level field of a JSON POST
// /v1/chat/completions request when the backend model matches a rule and the
// field's value is in that rule's mapping; every other request passes through
// byte-identical (the body is still reinstalled after a read)
func (p *Policy) Rewrite(r *http.Request) {
	if r.Method != http.MethodPost || r.URL.Path != completionsPath {
		return
	}
	if ct := r.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		return
	}
	model, ok := p.ModelPath(r.Context())
	if !ok {
		return // the backend model is unknown: keep the request untouched
	}
	rule, ok := p.matched(model)
	if !ok {
		return
	}
	body, readOK := reqbody.Read(r)
	if !readOK {
		return // the body was reinstalled untouched: never forward it empty
	}
	out := body
	if len(bytes.TrimSpace(body)) > 0 {
		val := gjson.GetBytes(body, rule.field)
		if val.Exists() {
			if mapped, has := rule.mapping[val.String()]; has {
				if updated, serr := sjson.SetBytes(body, rule.field, mapped); serr == nil {
					out = updated
					log.Printf("[thinking] %s %q -> %v (model %s)", rule.field, val.String(), mapped, model)
				}
			}
		}
	}
	reqbody.Restore(r, out)
}

// matched returns the first rule whose model regular expression matches the
// backend model path
func (p *Policy) matched(model string) (Rule, bool) {
	for _, r := range p.rules {
		if r.match.MatchString(model) {
			return r, true
		}
	}
	return Rule{}, false
}

// ModelPath returns the backend's current model path: the cached value while
// fresh, a lazy fetch otherwise (the first request fetches it, later requests
// are served from the cache until propsTTL expires). On a failed fetch the
// stale value is kept when one is cached; when no model path is known the
// request is left unrewritten (ok=false) and the next request retries the
// fetch. The failure warning is logged at most once per 30s
func (p *Policy) ModelPath(ctx context.Context) (string, bool) {
	p.mu.Lock()
	cached, fresh := p.modelPath, time.Now().Before(p.expires)
	p.mu.Unlock()
	if fresh {
		return cached, cached != ""
	}
	model, err := p.fetch(ctx)
	if err != nil {
		if cached != "" {
			return cached, true // stale beats blind: the mapping is usually model-family wide
		}
		if p.warnAllowed() {
			log.Printf("[thinking] backend model unknown (%v), chat completion requests pass through unrewritten; the next request retries", err)
		}
		return "", false
	}
	return model, true
}

// warnAllowed reports whether the rate-limited warning may be logged now (at
// most one per 30s, so an unreachable backend does not flood the log)
func (p *Policy) warnAllowed() bool {
	now := time.Now().Unix()
	last := p.warnThrottle.Load()
	if now-last < 30 {
		return false
	}
	return p.warnThrottle.CompareAndSwap(last, now)
}

// fetch lazily fetches the backend model path once and caches it: GET /props
// with the global backend key, reading the model_path field. A failed fetch
// caches nothing: the next request retries
func (p *Policy) fetch(ctx context.Context) (string, error) {
	fctx, cancel := context.WithTimeout(ctx, fetchTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(fctx, http.MethodGet, p.backend+"/props", nil)
	if err != nil {
		return "", err
	}
	if p.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+p.apiKey)
	}
	resp, err := p.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("GET /props: %w", err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", err
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("GET /props: %d", resp.StatusCode)
	}
	model := gjson.GetBytes(data, "model_path").String()
	if model == "" {
		return "", fmt.Errorf("GET /props: no model_path field")
	}
	p.mu.Lock()
	p.modelPath = model
	p.expires = time.Now().Add(p.propsTTL)
	p.mu.Unlock()
	return model, nil
}
