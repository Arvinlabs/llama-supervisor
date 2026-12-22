package tokenest

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// tokenizeServer serves the backend's POST /tokenize, returning n tokens and
// checking the prompt text it was given
func tokenizeServer(t *testing.T, n int, wantText string) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/tokenize" {
			http.NotFound(w, r)
			return
		}
		body, _ := io.ReadAll(r.Body)
		if wantText != "" && !strings.Contains(string(body), `"content":"`+wantText+`"`) {
			t.Errorf("/tokenize content = %s, want the prompt text %q", body, wantText)
		}
		var sb strings.Builder
		sb.WriteString(`{"tokens":[`)
		for i := 0; i < n; i++ {
			if i > 0 {
				sb.WriteString(",")
			}
			sb.WriteString("1")
		}
		sb.WriteString(`]}`)
		_, _ = w.Write([]byte(sb.String()))
	}))
}

// fakeCounter counts the text as runes and records every text it was asked
// to count, so a test can assert what the prefix cache actually sent
type fakeCounter struct {
	mu    sync.Mutex
	calls []string
}

func (f *fakeCounter) Count(_ context.Context, text string) (int, error) {
	f.mu.Lock()
	f.calls = append(f.calls, text)
	f.mu.Unlock()
	return len([]rune(text)), nil
}

func (f *fakeCounter) lastCalls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.calls...)
}

// the prefix cache: a text that extends the previous one counts only the new
// suffix (split exactly at the cached text's end), reusing the cached prefix's
// count; a text that does not extend it is recounted in full
func TestEstimateReusesThePrefix(t *testing.T) {
	fc := &fakeCounter{}
	e := &Estimator{counter: fc}

	turn := func(content string) []byte {
		return []byte(`{"messages":[{"role":"user","content":"` + content + `"}]}`)
	}
	first, err := e.Estimate(context.Background(), turn("hello world"))
	if err != nil {
		t.Fatal(err)
	}
	if first.Text != 11 || first.Reused != 0 {
		t.Fatalf("first Estimate = %+v; want Text 11, Reused 0", first)
	}

	// appends a turn: the new text extends the cached one, only the suffix
	// (", and more", everything past the cached text's end) goes to the
	// counter
	second, err := e.Estimate(context.Background(), turn("hello world, and more"))
	if err != nil {
		t.Fatal(err)
	}
	if second.Text != 21 || second.Reused != 11 {
		t.Fatalf("second Estimate = %+v; want Text 11+10=21, Reused 11", second)
	}

	// a text that shares no reusable prefix is recounted in full
	third, err := e.Estimate(context.Background(), turn("goodbye"))
	if err != nil {
		t.Fatal(err)
	}
	if third.Text != 7 || third.Reused != 0 {
		t.Fatalf("third Estimate = %+v; want Text 7, Reused 0", third)
	}

	want := []string{"hello world", ", and more", "goodbye"}
	got := fc.lastCalls()
	if len(got) != len(want) {
		t.Fatalf("counter calls = %q, want %q", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("counter call %d = %q, want %q", i, got[i], want[i])
		}
	}
}

// a text exactly equal to the cached one (a retry, a repeated request) reuses
// the cached count without another counter call: nothing is new to count, and
// the counter would choke on an empty remainder
func TestEstimateExactRepeatReusesWithoutRecount(t *testing.T) {
	fc := &fakeCounter{}
	e := &Estimator{counter: fc}
	body := []byte(`{"messages":[{"role":"user","content":"hello world"}]}`)
	first, err := e.Estimate(context.Background(), body)
	if err != nil {
		t.Fatal(err)
	}
	second, err := e.Estimate(context.Background(), body)
	if err != nil {
		t.Fatal(err)
	}
	if second.Text != first.Text || second.Reused != first.Text {
		t.Fatalf("repeat Estimate = %+v, want Text %d and Reused %d", second, first.Text, first.Text)
	}
	if calls := fc.lastCalls(); len(calls) != 1 || calls[0] != "hello world" {
		t.Errorf("counter calls = %q, want exactly one full count", calls)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.cache) != 1 {
		t.Errorf("cache holds %d entries after a repeat, want 1 (no duplicate)", len(e.cache))
	}
}

// a cached entry whose text is longer than the shared prefix (a branched or
// edited conversation) must NOT be reused: its stored count covers bytes the
// new text does not have, so the text is recounted in full
func TestEstimateNoReuseWhenCachedIsNotAPrefix(t *testing.T) {
	fc := &fakeCounter{}
	e := &Estimator{counter: fc}
	// seed the cache with a longer text that the new input only partially shares
	e.store("hello world again and again", 27)

	turn := func(content string) []byte {
		return []byte(`{"messages":[{"role":"user","content":"` + content + `"}]}`)
	}
	// the new text is shorter than the cached one and diverges from it
	got, err := e.Estimate(context.Background(), turn("hello world"))
	if err != nil {
		t.Fatal(err)
	}
	// reuse would have reported 27 + 5 = 32; the whole text is 11 runes
	if got.Text != 11 || got.Reused != 0 {
		t.Fatalf("Estimate = %+v; want Text 11, Reused 0 (a diverged cache is not reusable)", got)
	}
	want := []string{"hello world"}
	if calls := fc.lastCalls(); len(calls) != 1 || calls[0] != want[0] {
		t.Errorf("counter calls = %q, want %q", calls, want)
	}
}

// concurrent conversations: interleaved requests from two growing chats each
// reuse their own cached prefix (the LRU keeps both), so neither pays for a
// full recount on every turn
func TestEstimateReusesMultipleConversations(t *testing.T) {
	fc := &fakeCounter{}
	e := &Estimator{counter: fc}

	conv := func(system, content string) []byte {
		return []byte(`{"system":"` + system + `","messages":[{"role":"user","content":"` + content + `"}]}`)
	}
	// turn 1 of each conversation: counted in full
	a1, err := e.Estimate(context.Background(), conv("AAA", "alpha question"))
	if err != nil {
		t.Fatal(err)
	}
	b1, err := e.Estimate(context.Background(), conv("BBB", "beta question"))
	if err != nil {
		t.Fatal(err)
	}
	if a1.Reused != 0 || b1.Reused != 0 {
		t.Fatalf("first turns reused prefixes: A %+v, B %+v; want Reused 0", a1, b1)
	}

	// turn 2 of each, interleaved: each extends its own cached text
	a2, err := e.Estimate(context.Background(), conv("AAA", "alpha question follow-up"))
	if err != nil {
		t.Fatal(err)
	}
	b2, err := e.Estimate(context.Background(), conv("BBB", "beta question once more"))
	if err != nil {
		t.Fatal(err)
	}
	if a2.Reused != len("AAAalpha question") {
		t.Errorf("A turn 2 Reused = %d, want %d (A's cached prefix)", a2.Reused, len("AAAalpha question"))
	}
	if b2.Reused != len("BBBbeta question") {
		t.Errorf("B turn 2 Reused = %d, want %d (B's cached prefix)", b2.Reused, len("BBBbeta question"))
	}

	// 4 counter calls, each carrying only the new suffix from turn 2 on
	want := []string{
		"AAAalpha question",
		"BBBbeta question",
		" follow-up",
		" once more",
	}
	got := fc.lastCalls()
	if len(got) != len(want) {
		t.Fatalf("counter calls = %q, want %q", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("counter call %d = %q, want %q", i, got[i], want[i])
		}
	}
}

// the reuse goes through the backend counter too: the second /tokenize call
// carries only the new suffix, not the whole growing prompt
func TestEstimatePrefixReuseWithBackend(t *testing.T) {
	var mu sync.Mutex
	var payloads []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		payloads = append(payloads, string(b))
		mu.Unlock()
		_, _ = w.Write([]byte(`{"tokens":[1,2,3]}`))
	}))
	defer srv.Close()
	e := New(srv.URL, "")

	turn := func(content string) []byte {
		return []byte(`{"messages":[{"role":"user","content":"` + content + `"}]}`)
	}
	if _, err := e.Estimate(context.Background(), turn("hello world")); err != nil {
		t.Fatal(err)
	}
	got, err := e.Estimate(context.Background(), turn("hello world, and more"))
	if err != nil {
		t.Fatal(err)
	}
	// the mock backend answers 3 tokens per call: the cached prefix contributes
	// its cached 3, the suffix adds another 3
	if got.Reused != 3 || got.Text != 6 {
		t.Errorf("Estimate = %+v; want Text 6, Reused 3 (the cached prefix's count)", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(payloads) != 2 {
		t.Fatalf("got %d /tokenize calls, want 2", len(payloads))
	}
	if !strings.Contains(payloads[1], `"content":", and more"`) {
		t.Errorf("second /tokenize payload = %s, want only the new suffix", payloads[1])
	}
}

// with the real tiktoken counter the reused-prefix estimate stays close to the
// exact count of the full text (the boundary split costs at most a token or two)
func TestEstimatePrefixReuseStaysAccurate(t *testing.T) {
	e := NewTiktoken("")
	turn := func(content string) []byte {
		return []byte(`{"messages":[{"role":"user","content":"` + content + `"}]}`)
	}
	if _, err := e.Estimate(context.Background(), turn("The quick brown fox jumps")); err != nil {
		t.Fatal(err)
	}
	growing := "The quick brown fox jumps over the lazy dog, then it sleeps all day"
	got, err := e.Estimate(context.Background(), turn(growing))
	if err != nil {
		t.Fatal(err)
	}
	exact, err := NewTiktoken("").Estimate(context.Background(), turn(growing))
	if err != nil {
		t.Fatal(err)
	}
	if got.Reused == 0 {
		t.Fatalf("Reused = 0, want the shared prefix counted once")
	}
	if diff := got.Text - exact.Text; diff < -2 || diff > 2 {
		t.Errorf("reused-prefix Text = %d, exact = %d; want within 2 tokens", got.Text, exact.Text)
	}
}

func TestExtractPrompt(t *testing.T) {
	body := []byte(`{
		"system":"sys",
		"tools":[{"type":"function","function":{"name":"f","description":"d"}}],
		"messages":[
			{"role":"user","content":[{"type":"text","text":"hi"},{"type":"image_url","image_url":{"url":"x"}}]},
			{"role":"assistant","reasoning_content":"let me think","content":"ok","tool_calls":[{"function":{"name":"f","arguments":"{\"a\":1}"}}]},
			{"role":"user","content":"world"}
		]
	}`)
	text, images, nMsg, nCalls, toolsBytes := extractPrompt(body)
	if images != 1 {
		t.Errorf("images = %d, want 1", images)
	}
	if nMsg != 3 {
		t.Errorf("nMsg = %d, want 3", nMsg)
	}
	if nCalls != 1 {
		t.Errorf("nCalls = %d, want 1", nCalls)
	}
	// the tool call goes in as its raw JSON, not split into name/arguments
	if !strings.Contains(text, `{"function":{"name":"f","arguments":"{\"a\":1}"}}`) {
		t.Errorf("extracted text %q missing the raw tool call JSON", text)
	}
	if toolsBytes == 0 {
		t.Errorf("toolsBytes = 0, want the tools definitions' raw size")
	}
	for _, want := range []string{"sys", "hi", "ok", "f", "world", `"description":"d"`, "let me think"} {
		if !strings.Contains(text, want) {
			t.Errorf("extracted text %q missing %q", text, want)
		}
	}
}

// the count is the backend's own: the prompt text is sent to POST /tokenize and
// its token list is what the estimate reports (plus the fixed parts)
func TestEstimateExactFromBackend(t *testing.T) {
	srv := tokenizeServer(t, 5, "hello world")
	defer srv.Close()
	e := New(srv.URL, "")
	body := []byte(`{"messages":[{"role":"user","content":"hello world"}]}`)
	// 5 exact tokens + 0 images + 1 message * 4 overhead
	if got, err := e.Estimate(context.Background(), body); err != nil || got.Tokens != 9 || got.Text != 5 || got.NMsg != 1 {
		t.Fatalf("Estimate = %+v, %v; want Tokens 9, Text 5, NMsg 1, nil", got, err)
	}
}

func TestEstimateSendsTheBackendKey(t *testing.T) {
	var auth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth = r.Header.Get("Authorization")
		_, _ = w.Write([]byte(`{"tokens":[1]}`))
	}))
	defer srv.Close()
	e := New(srv.URL, "sk-local")
	if _, err := e.Estimate(context.Background(), []byte(`{"messages":[{"role":"user","content":"x"}]}`)); err != nil {
		t.Fatal(err)
	}
	if auth != "Bearer sk-local" {
		t.Fatalf("/tokenize Authorization = %q, want the global key", auth)
	}
}

// no heuristic guess: without a working tokenizer the estimate is an error
func TestEstimateFailsWithoutBackend(t *testing.T) {
	e := New("", "")
	body := []byte(`{"messages":[{"role":"user","content":"hello world"}]}`)
	if n, err := e.Estimate(context.Background(), body); err == nil {
		t.Fatalf("Estimate = %d, nil; want an error (no tokenizer configured)", n)
	}
}

func TestEstimateFailsWhenTokenizeFails(t *testing.T) {
	for name, status := range map[string]int{
		"server error":      http.StatusInternalServerError,
		"not found":         http.StatusNotFound,
		"bad request":       http.StatusBadRequest,
		"unavailable (429)": http.StatusTooManyRequests,
		"gateway (502)":     http.StatusBadGateway,
	} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(status)
			}))
			defer srv.Close()
			e := New(srv.URL, "")
			body := []byte(`{"messages":[{"role":"user","content":"hello world"}]}`)
			if n, err := e.Estimate(context.Background(), body); err == nil {
				t.Fatalf("Estimate = %d, nil; want an error (tokenize answered %d)", n, status)
			}
		})
	}
}

// an empty token list means the backend could not tokenize the text: an error,
// never a silent zero
func TestEstimateFailsOnEmptyTokenList(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"tokens":[]}`))
	}))
	defer srv.Close()
	e := New(srv.URL, "")
	if n, err := e.Estimate(context.Background(), []byte(`{"messages":[{"role":"user","content":"hi"}]}`)); err == nil {
		t.Fatalf("Estimate = %d, nil; want an error", n)
	}
}

// the image parts and the per-message overhead are added to the backend's text
// count, and a body without text needs no tokenize call at all
func TestEstimateFixedParts(t *testing.T) {
	srv := tokenizeServer(t, 1, "")
	defer srv.Close()
	e := New(srv.URL, "")
	body := []byte(`{"messages":[{"role":"user","content":[{"type":"text","text":"hi"},{"type":"image_url","image_url":{"url":"x"}}]}]}`)
	// 1 exact token + 1 image * 256 + 1 message * 4 overhead
	if got, err := e.Estimate(context.Background(), body); err != nil || got.Tokens != 1+defaultImageTokens+perMessageOverhead || got.Images != 1 {
		t.Fatalf("Estimate = %+v, %v; want Tokens %d, Images 1, nil", got, err, 1+defaultImageTokens+perMessageOverhead)
	}

	noText := New("", "") // unreachable: no text means no tokenize call
	body = []byte(`{"messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"x"}}]}]}`)
	if got, err := noText.Estimate(context.Background(), body); err != nil || got.Tokens != defaultImageTokens+perMessageOverhead {
		t.Fatalf("Estimate = %+v, %v; want Tokens %d, nil", got, err, defaultImageTokens+perMessageOverhead)
	}
	// a body without messages cannot be judged by the caller (0)
	if got, err := noText.Estimate(context.Background(), []byte(`{}`)); err != nil || got.Tokens != 0 {
		t.Fatalf("Estimate({}) = %+v, %v; want Tokens 0, nil", got, err)
	}
}

// the tiktoken counter counts the text locally with the OpenAI family's BPE
// encoding (cl100k_base): no backend round-trip, so the estimate works even
// though the estimator is pointed at nothing, and the fixed parts still apply
func TestEstimateTiktokenNeedsNoBackend(t *testing.T) {
	e := NewTiktoken("")
	body := []byte(`{"messages":[{"role":"user","content":"hello world"}]}`)
	// cl100k_base encodes "hello world" as two tokens
	if got, err := e.Estimate(context.Background(), body); err != nil || got.Tokens != 2+perMessageOverhead || got.Text != 2 || got.NMsg != 1 {
		t.Fatalf("Estimate = %+v, %v; want Tokens %d, Text 2, NMsg 1, nil", got, err, 2+perMessageOverhead)
	}
}

// an empty model name, a name tiktoken does not know, and a known name whose
// encoding is cl100k_base must all yield the same count
func TestEstimateTiktokenModelFallsBackToCl100k(t *testing.T) {
	body := []byte(`{"messages":[{"role":"user","content":"hello world 你好"}]}`)
	var want int
	for i, model := range []string{"", "gpt-4", "no/such-model"} {
		got, err := NewTiktoken(model).Estimate(context.Background(), body)
		if err != nil || got.Text == 0 {
			t.Fatalf("%d: Estimate(%q) = %+v, %v; want a non-zero count", i, model, got, err)
		}
		if i == 0 {
			want = got.Text
		} else if got.Text != want {
			t.Fatalf("%d: Estimate(%q) Text = %d, want %d (cl100k_base)", i, model, got.Text, want)
		}
	}
}

func TestRealRequestBody(t *testing.T) {
	// the user's real request; the base64 payload is shortened - extractPrompt
	// only counts image parts, it never reads the URL value, so parsing is
	// byte-identical for the purposes of token counting
	body := []byte(`{
  "model": "qwen-local",
  "messages": [
    {"role": "system", "content": "You are a helpful assistant.\nCurrent date: 2026-10-26\n"},
    {"role": "user", "content": "hi"},
    {"role": "assistant", "content": "Hey! 👋 How's it going? What can I help you with today?",
     "reasoning_content": "The user said \"hi\" - a simple greeting. I should respond warmly and casually.\n"},
    {"role": "user", "content": [
      {"type": "text", "text": "你好"},
      {"type": "image_url", "image_url": {"url": "data:image/png;base64,iVBORw0KGgoshortened"}}
    ]}
  ],
  "stream": true,
  "tools": [
    {"type": "function", "function": {"name": "calc",
     "description": "Evaluate a math expression. Supports + - * / // % ( ), ^ or ** for power (e.g. 2^10, right-associative), sqrt(x) or √x for square root (e.g. √16, √(2+2)). Example: 2^10+√16",
     "parameters": {"properties": {"expr": {"type": "string"}}, "required": ["expr"], "type": "object"}}}
  ],
  "stream_options": {"include_usage": true},
  "reasoning_effort": "medium"
}`)

	text, images, nMsg, _, toolsBytes := extractPrompt(body)
	t.Logf("images=%d nMsg=%d toolsBytes=%d", images, nMsg, toolsBytes)
	t.Logf("extracted text (%d bytes):\n%s", len(text), text)

	if images != 1 {
		t.Errorf("images = %d, want 1", images)
	}
	if nMsg != 4 {
		t.Errorf("nMsg = %d, want 4", nMsg)
	}
	if toolsBytes <= 0 {
		t.Errorf("toolsBytes = %d, want > 0", toolsBytes)
	}
	// every piece of prompt text must be present exactly once
	for _, want := range []string{
		"You are a helpful assistant.",
		"Current date: 2026-10-26",
		"hi",
		`The user said "hi" - a simple greeting. I should respond warmly and casually.`, // the sent-back reasoning
		"How's it going?",
		"你好",
		"calc",
		"Evaluate a math expression",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("extracted text missing %q", want)
		}
	}
	// nothing that is not prompt text may leak in
	for _, bad := range []string{
		`"role"`,           // JSON structure
		"qwen-local",       // model field
		"stream_options",   // request parameters
		"reasoning_effort", // request parameter
		"include_usage",    // request parameter
		"iVBORw0KGgo",      // image base64 (counted as a flat part, not texted)
	} {
		if strings.Contains(text, bad) {
			t.Errorf("extracted text wrongly contains %q", bad)
		}
	}

	// end-to-end estimate with a mock tokenizer
	var sawText string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		sawText = string(b)
		_, _ = w.Write([]byte(`{"tokens":[1,2,3]}`))
	}))
	defer srv.Close()
	e := New(srv.URL, "")
	got, err := e.Estimate(context.Background(), body)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("Result: %+v", got)
	if got.Text != 3 {
		t.Errorf("Text = %d, want the mock's 3", got.Text)
	}
	want := 3 + defaultImageTokens + perMessageOverhead*4
	if got.Tokens != want {
		t.Errorf("Tokens = %d, want %d", got.Tokens, want)
	}
	if !strings.Contains(sawText, "warmly") {
		t.Errorf("/tokenize payload missing the sent-back reasoning text")
	}
	if strings.Contains(sawText, "iVBORw0KGgo") {
		t.Errorf("/tokenize payload contains image base64")
	}
}

func TestToolsDefinitionsAreTexted(t *testing.T) {
	body := []byte(`{
  "model": "qwen-local",
  "messages": [
    {"role": "system", "content": "You are a helpful assistant.\nCurrent date: 2026-10-26\n"},
    {"role": "user", "content": "hi"}
  ],
  "stream": true,
  "tools": [
    {"type": "function", "function": {"name": "calc",
     "description": "Evaluate a math expression. Supports + - * / // % ( ), ^ or ** for power (e.g. 2^10, right-associative), sqrt(x) or \u221ax for square root (e.g. \u221a16, \u221a(2+2)). Example: 2^10+\u221a16",
     "parameters": {"properties": {"expr": {"type": "string"}}, "required": ["expr"], "type": "object"}}}
  ],
  "stream_options": {"include_usage": true},
  "reasoning_effort": "medium"
}`)

	text, _, nMsg, nCalls, toolsBytes := extractPrompt(body)
	if nMsg != 2 || nCalls != 0 {
		t.Fatalf("nMsg=%d nCalls=%d, want 2 0", nMsg, nCalls)
	}
	if toolsBytes != 381 {
		t.Errorf("toolsBytes = %d, want 381 (the raw tools array)", toolsBytes)
	}
	for _, want := range []string{`{"type": "function"`, "calc", "Evaluate a math expression", `"expr"`, `"required"`} {
		if !strings.Contains(text, want) {
			t.Errorf("extracted text missing the tools content %q", want)
		}
	}

	// end-to-end: the tools JSON must reach the /tokenize payload
	var saw string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		saw = string(b)
		_, _ = w.Write([]byte(`{"tokens":[1]}`))
	}))
	defer srv.Close()
	got, err := New(srv.URL, "").Estimate(context.Background(), body)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(saw, "Evaluate a math expression") {
		t.Errorf("/tokenize payload missing the tools definitions")
	}
	// 1 (text) + 0 images + 4 (nMsg 2) * 4 overhead
	if got.Tokens != 1+perMessageOverhead*2 {
		t.Errorf("Tokens = %d, want %d", got.Tokens, 1+perMessageOverhead*2)
	}
	t.Logf("Result: %+v", got)
}
