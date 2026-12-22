package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log"
	"mime"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"

	"github.com/Arvinlabs/llama-supervisor/internal/config"
	"github.com/Arvinlabs/llama-supervisor/internal/localctx"
	"github.com/Arvinlabs/llama-supervisor/internal/reqbody"
	"github.com/Arvinlabs/llama-supervisor/internal/tokenest"
)

// maxCloudRouteBody bodies larger than this are never routed (kept local):
// they already far exceed any local context and buffering them buys nothing.
// It is a variable only so the tests can exercise the boundary with a small body
var maxCloudRouteBody = 32 << 20

// llamaCppOnlyParams are request fields specific to the llama.cpp server that
// OpenAI-compatible cloud endpoints may reject with a 400; they are stripped
// from bodies routed to the cloud. All of them are optional sampling parameters
// - removing them changes the generation distribution on the cloud, never the
// correctness of the request. Standard OpenAI fields (logit_bias, seed, ...) are
// deliberately kept: the cloud endpoint is expected to honor them
var llamaCppOnlyParams = []string{
	"cache_prompt", "penalty_last_n", "min_p", "typical_p", "repeat_penalty",
	"mirostat", "mirostat_tau", "mirostat_eta", "n_keep", "top_k", "penalty_alpha",
}

// cloudTransportTimeouts are the cloud HTTP transport's connection-level
// timeouts: a black-holed cloud endpoint then fails (and can be failed over)
// instead of hanging the request forever. The body transfer itself is not
// time-limited (a long generation may legitimately take minutes)
const (
	cloudDialTimeout           = 10 * time.Second
	cloudTLSHandshakeTimeout   = 10 * time.Second
	cloudResponseHeaderTimeout = 2 * time.Minute
	cloudIdleConnTimeout       = 90 * time.Second
)

// newCloudTransport builds the HTTP transport for the cloud endpoint: a clone of
// the default transport with explicit dial/TLS/response-header timeouts
func newCloudTransport() *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.DialContext = (&net.Dialer{Timeout: cloudDialTimeout, KeepAlive: 30 * time.Second}).DialContext
	t.TLSHandshakeTimeout = cloudTLSHandshakeTimeout
	t.ResponseHeaderTimeout = cloudResponseHeaderTimeout
	t.IdleConnTimeout = cloudIdleConnTimeout
	return t
}

// cloudRouter decides per request whether a chat completion goes to the cloud:
// it buffers the request body (always reinstalled, so whichever proxy is
// picked can read it), estimates the prompt size with the tokenest estimator,
// and routes to the cloud when the estimate plus the reserved output does not
// fit in the local context window (localctx) times the threshold
type cloudRouter struct {
	cfg            config.CloudGroup
	threshold      float64
	outputReserve  int
	estimateMargin float64
	thinkingField  string // request field that signals thinking mode (cloud.paramOverrides.thinkingField)
	localCtx       *localctx.Provider
	estimator      *tokenest.Estimator
	tokenizerName  string        // the counter that feeds the estimate ("backend" / "tiktoken/<encoding>"), for the logs
	sem            chan struct{} // cloud concurrency slots; nil means unlimited
	warnThrottle   atomic.Int64  // seconds of the last "context window unknown" warning (rate limit)
}

// newCloudEstimator builds the prompt-size estimator from the cloud group's
// tokenizer option: tiktoken by default, counting the text locally with the
// OpenAI-compatible BPE encoding (no backend dependency for the count); the
// local backend's own tokenizer when cloud.tokenizer is "backend". It
// reports the counter's name ("tiktoken" / "backend") for the logs
func newCloudEstimator(cfg config.Config, backend string) (*tokenest.Estimator, string) {
	if strings.EqualFold(cfg.Cloud.Tokenizer, "backend") {
		return tokenest.New(backend, cfg.ApiKey), "backend"
	}
	est := tokenest.NewTiktoken(cfg.Cloud.TiktokenModel)
	return est, est.CounterName() // the encoding actually in use, e.g. "tiktoken/cl100k_base"
}

func newCloudRouter(cfg config.Config, backend string) *cloudRouter {
	estimator, tokenizerName := newCloudEstimator(cfg, backend)
	cr := &cloudRouter{
		cfg:            *cfg.Cloud,
		threshold:      config.CloudThreshold(cfg),
		outputReserve:  config.CloudOutputReserve(cfg),
		estimateMargin: config.CloudEstimateMargin(cfg),
		thinkingField:  config.CloudThinkingField(cfg),
		localCtx:       localctx.New(backend, cfg.ApiKey, cfg.Cloud.LocalMaxTokens),
		estimator:      estimator,
		tokenizerName:  tokenizerName,
	}
	if n := cfg.Cloud.MaxConcurrency; n > 0 {
		cr.sem = make(chan struct{}, n)
	}
	return cr
}

// acquire waits for a free cloud concurrency slot, reporting false when the
// client went away (ctx canceled) while waiting; it is a no-op when the limit is
// not configured (cloud.maxConcurrency 0)
func (cr *cloudRouter) acquire(ctx context.Context) bool {
	if cr.sem == nil {
		return true
	}
	select {
	case cr.sem <- struct{}{}:
		return true
	case <-ctx.Done():
		return false
	}
}

// release frees a cloud concurrency slot acquired by acquire
func (cr *cloudRouter) release() {
	if cr.sem != nil {
		<-cr.sem
	}
}

// Route buffers the request body and reports whether the request should be
// routed to the cloud. It returns no routing for every request that is not a
// JSON POST /v1/chat/completions or that cannot be judged (oversized body,
// estimation or context window lookup failed): those go to the local backend,
// the status quo. The body is reinstalled in all cases
func (cr *cloudRouter) Route(ctx context.Context, r *http.Request) bool {
	if r.Method != http.MethodPost || r.URL.Path != completionsPath {
		return false
	}
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		return false
	}
	orig := r.Body
	body, err := io.ReadAll(io.LimitReader(orig, int64(maxCloudRouteBody)+1))
	if err != nil || len(body) > maxCloudRouteBody {
		// not judgeable: keep the request local with its body fully intact. The
		// oversized prefix was buffered, the unread remainder is still in the
		// original reader, so replaying both reproduces the client's body exactly
		// (Content-Length is untouched, so the backend reads the whole request)
		reqbody.Replay(r, body, orig)
		return false
	}
	_ = orig.Close()
	defer restoreBody(r, body)
	// the size comes from the configured tokenizer (the local backend's own
	// tokenizer, or the local tiktoken encoding) and nowhere else: when it
	// cannot be obtained the request is not judged and stays local
	est, estErr := cr.estimator.Estimate(ctx, body)
	if estErr != nil {
		log.Printf("[cloud] prompt estimation failed (%v), keeping the request local: %s", estErr, r.URL.Path)
		return false
	}
	nctx, ctxErr := cr.localCtx.ContextWindow(ctx)
	if ctxErr != nil || nctx <= 0 {
		if cr.warnAllowed() {
			log.Printf("[cloud] local context window unknown (%v), keeping the request local", ctxErr)
		}
		return false
	}
	reserve := cr.outputReserve
	// the client's own output cap dominates the decision when it is larger than the default reserve
	for _, field := range []string{"max_tokens", "max_completion_tokens"} {
		if mt := int(gjson.GetBytes(body, field).Int()); mt > reserve {
			reserve = mt
		}
	}
	limit := int(float64(nctx) * cr.threshold)
	// the estimate is a lower bound (image parts and the chat template's rendering
	// are only approximated): it is scaled by the margin before the decision, the
	// exact output reserve is not
	route := int(float64(est.Tokens)*cr.estimateMargin)+reserve > limit
	log.Printf("[cloud] est=%d (raw %d, reuse %d, margin %g, images %d, msgs %d, calls %d, tools %dB, reserve %d, tokenizer %s) limit=%d (n_ctx=%d) -> %s",
		int(float64(est.Tokens)*cr.estimateMargin)+reserve, est.Tokens, est.Reused, cr.estimateMargin,
		est.Images, est.NMsg, est.Calls, est.Tools, reserve, cr.tokenizerName, limit, nctx, targetName(route))
	return route
}

// warnAllowed reports whether the rate-limited warning may be logged now (at
// most one per 30s, so a permanently unknown context window does not flood the log)
func (cr *cloudRouter) warnAllowed() bool {
	now := time.Now().Unix()
	last := cr.warnThrottle.Load()
	if now-last < 30 {
		return false
	}
	return cr.warnThrottle.CompareAndSwap(last, now)
}

// restoreBody reinstalls a (possibly replaced) request body, updating
// ContentLength (the old reader was drained, so even the unchanged case must be
// reinstalled or the proxy would forward an empty body)
func restoreBody(r *http.Request, body []byte) {
	reqbody.Restore(r, body)
}

// setAuth overrides the outbound Authorization header with the cloud key; it
// runs after the request policy's virtual-key rewrite, so client keys (virtual
// or real) never reach the cloud
func (cr *cloudRouter) setAuth(r *http.Request) {
	r.Header.Set("Authorization", "Bearer "+cr.cfg.APIKey)
}

// rewriteModel rewrites the model field to the configured cloud model name
// (no-op when the name is unset); everything else passes through untouched
func (cr *cloudRouter) rewriteModel(r *http.Request) {
	if cr.cfg.Model == "" || r.Method != http.MethodPost || r.URL.Path != completionsPath {
		return
	}
	body, ok := reqbody.Read(r)
	if !ok {
		return // the body was reinstalled untouched: never forward it empty
	}
	out := body
	if len(bytes.TrimSpace(body)) > 0 {
		if updated, serr := sjson.SetBytes(body, "model", cr.cfg.Model); serr == nil {
			out = updated
		}
	}
	restoreBody(r, out)
}

// applyParamOverrides writes the cloud.paramOverrides set matching the
// request's mode into the body (set when the field is absent, replaced when
// present, deleted with the special value "-"; dotted paths allowed). The two
// sets are independent: a request in thinking mode (cloud.paramOverrides.
// thinkingField carries an enabled value) only gets the Thinking set, any
// other request only gets the NonThinking set. It runs after
// sanitizeCloudBody in the cloud proxy's Rewrite, so an override of a
// stripped llama.cpp-only field still lands on the cloud body; a body
// carrying no overrides passes through untouched
func (cr *cloudRouter) applyParamOverrides(r *http.Request) {
	o := cr.cfg.ParamOverrides
	if o == nil || (len(o.NonThinking) == 0 && len(o.Thinking) == 0) ||
		r.Method != http.MethodPost || r.URL.Path != completionsPath {
		return
	}
	body, ok := reqbody.Read(r)
	if !ok {
		return // the body was reinstalled untouched: never forward it empty
	}
	out := body
	if len(bytes.TrimSpace(body)) > 0 {
		// the thinking mode is judged on the body as the client sent it, before
		// any override is written: an override of the thinking field itself
		// cannot flip the classification
		set := o.NonThinking
		if isThinkingValue(gjson.GetBytes(body, cr.thinkingField)) {
			set = o.Thinking
		}
		out = setOverrides(out, set)
	}
	restoreBody(r, out)
}

// overrideDeletes is the override value that removes the field from the body
// instead of writing it (the string "-", a YAML scalar)
const overrideDeletes = "-"

// setOverrides writes overrides into a JSON body: absent fields are added,
// present ones replaced (a dotted key writes a nested path); the value "-"
// deletes the field instead (a no-op when it is absent); a failed write
// leaves the body as it was
func setOverrides(body []byte, overrides map[string]any) []byte {
	for k, v := range overrides {
		if s, ok := v.(string); ok && s == overrideDeletes {
			if updated, derr := sjson.DeleteBytes(body, k); derr == nil {
				body = updated
			}
			continue
		}
		if updated, serr := sjson.SetBytes(body, k, v); serr == nil {
			body = updated
		}
	}
	return body
}

// isThinkingValue reports whether the value of cloud.paramOverrides.thinkingField signals
// thinking mode: true, a non-zero number, a string other than an "off" word
// ("", none, off, disabled, false, no), a non-empty object ({"type":"enabled"}
// or {"enabled":true} included) or a non-empty array. Absent, null, false, 0,
// "off" words, an empty object/array or an object whose "enabled"/"type" is
// off are non-thinking
func isThinkingValue(v gjson.Result) bool {
	if !v.Exists() || v.Type == gjson.Null {
		return false
	}
	switch v.Type {
	case gjson.True:
		return true
	case gjson.False:
		return false
	case gjson.Number:
		return v.Float() != 0
	case gjson.String:
		switch strings.ToLower(strings.TrimSpace(v.String())) {
		case "", "none", "off", "disabled", "false", "no":
			return false
		}
		return true
	}
	if v.IsObject() {
		if e := v.Get("enabled"); e.Exists() {
			return isThinkingValue(e)
		}
		if t := v.Get("type"); t.Exists() {
			return isThinkingValue(t)
		}
		return len(v.Map()) > 0
	}
	if v.IsArray() {
		return len(v.Array()) > 0
	}
	return false
}

// sanitizeCloudBody strips the llama.cpp-specific fields (llamaCppOnlyParams)
// from the request body before it is sent to the cloud; a body carrying none
// of them passes through byte-identical
func sanitizeCloudBody(r *http.Request) {
	if r.Method != http.MethodPost || r.URL.Path != completionsPath {
		return
	}
	body, ok := reqbody.Read(r)
	if !ok {
		return // the body was reinstalled untouched: never forward it empty
	}
	for _, f := range llamaCppOnlyParams {
		if gjson.GetBytes(body, f).Exists() {
			if updated, derr := sjson.DeleteBytes(body, f); derr == nil {
				body = updated
			}
		}
	}
	restoreBody(r, body)
}

// targetName is the access-log tag of the backend a request went to
func targetName(cloud bool) string {
	if cloud {
		return "cloud"
	}
	return "local"
}

// cloudErrorHandler handles the transport-level failures of the cloud proxy
// (connect/timeout/reset before any response): the request is never retried
// anywhere, the client gets a 502 with an OpenAI-format error object. A response
// the cloud actually sent (any status) is always passed through to the client
func (p *Supervisor) cloudErrorHandler(w http.ResponseWriter, r *http.Request, err error) {
	if cerr := r.Context().Err(); cerr != nil {
		// the client already disconnected: the cloud request was aborted early, not a cloud failure
		log.Printf("[cloud] client disconnected, cloud aborted: %s %s (%v)", r.Method, r.URL.Path, err)
		writeCloudError(w, http.StatusBadGateway)
		return
	}
	log.Printf("[cloud] %s %s: %v", r.Method, r.URL.Path, err)
	writeCloudError(w, http.StatusBadGateway)
}

// writeCloudError replies with an OpenAI-format error object: clients are
// OpenAI-compatible (SDKs expect {"error":{...}} on failures, not a plain-text
// body), and the shape matches the request policy's own 401 rejection
func writeCloudError(w http.ResponseWriter, status int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]any{
			"message": "cloud unavailable",
			"type":    "server_error",
			"code":    "cloud_unavailable",
		},
	})
}
