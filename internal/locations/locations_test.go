package locations

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Arvinlabs/llama-supervisor/internal/config"
)

func newPolicy(t *testing.T, rules []config.LocationRule) *Policy {
	t.Helper()
	p, err := New(&config.LocationsGroup{Enable: true, Rules: rules}, nil, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return p
}

func TestRouteAndHeaderOverride(t *testing.T) {
	var gotPath, gotAuth, gotCustom, gotClient string
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		gotCustom = r.Header.Get("X-Custom")
		gotClient = r.Header.Get("X-Client")
		w.WriteHeader(http.StatusTeapot)
	}))
	defer target.Close()

	p := newPolicy(t, []config.LocationRule{{
		Paths:   []string{"/v1/embeddings"},
		Backend: target.URL,
		Headers: map[string]string{"Authorization": "Bearer sk-group", "X-Custom": "v"},
	}})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/embeddings", nil)
	req.Header.Set("Authorization", "Bearer client-key") // overridden by the group
	req.Header.Set("X-Client", "kept")                   // not configured: passes through
	proxy, backend := p.Route(req)
	if proxy == nil {
		t.Fatal("Route: matched path returned no proxy")
	}
	if backend != target.URL {
		t.Errorf("backend = %q, want %q", backend, target.URL)
	}
	proxy.ServeHTTP(rec, req)
	if gotPath != "/v1/embeddings" {
		t.Errorf("backend path = %q, want /v1/embeddings", gotPath)
	}
	if gotAuth != "Bearer sk-group" {
		t.Errorf("Authorization = %q, want the group's value", gotAuth)
	}
	if gotCustom != "v" {
		t.Errorf("X-Custom = %q, want v", gotCustom)
	}
	if gotClient != "kept" {
		t.Errorf("X-Client = %q, want kept (unconfigured headers pass through)", gotClient)
	}
	if rec.Code != http.StatusTeapot {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusTeapot)
	}
}

func TestRouteMissStaysOnNormalRouting(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("unmatched request reached the location backend")
	}))
	defer target.Close()

	p := newPolicy(t, []config.LocationRule{{
		Paths:   []string{"/v1/embeddings"},
		Backend: target.URL,
	}})

	if proxy, backend := p.Route(httptest.NewRequest(http.MethodGet, "/v1/chat/completions", nil)); proxy != nil || backend != "" {
		t.Fatalf("Route: unmatched path routed to %v %q", proxy, backend)
	}
}

func TestLongestPrefixWins(t *testing.T) {
	// two backends, one with a longer prefix under the same root
	var served string
	short := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { served = "short" }))
	defer short.Close()
	long := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { served = "long" }))
	defer long.Close()

	// rule order deliberately puts the shorter prefix first: the sort must fix it
	p := newPolicy(t, []config.LocationRule{
		{Paths: []string{"/api"}, Backend: short.URL},
		{Paths: []string{"/api/v2"}, Backend: long.URL},
	})

	for _, tc := range []struct{ path, want string }{
		{"/api/v2/models", "long"},
		{"/api/v1/models", "short"},
	} {
		served = ""
		proxy, _ := p.Route(httptest.NewRequest(http.MethodGet, tc.path, nil))
		if proxy == nil {
			t.Fatalf("Route(%s): not matched", tc.path)
		}
		proxy.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, tc.path, nil))
		if served != tc.want {
			t.Errorf("Route(%s) went to %q, want %q", tc.path, served, tc.want)
		}
	}
}

func TestNewRejectsBadBackend(t *testing.T) {
	if _, err := New(&config.LocationsGroup{Enable: true, Rules: []config.LocationRule{
		{Paths: []string{"/x"}, Backend: "not-a-url"},
	}}, nil, nil); err == nil {
		t.Fatal("New: bad backend accepted")
	}
}

// tapTransport records every outbound request that passes through it
type tapTransport struct {
	inner http.RoundTripper
	seen  *int
}

func (t *tapTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	*t.seen++
	return t.inner.RoundTrip(r)
}

func TestTransportIsApplied(t *testing.T) {
	var seen int
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer target.Close()

	p, err := New(&config.LocationsGroup{Enable: true, Rules: []config.LocationRule{
		{Paths: []string{"/api"}, Backend: target.URL},
	}}, &tapTransport{inner: http.DefaultTransport, seen: &seen}, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	proxy, _ := p.Route(httptest.NewRequest(http.MethodGet, "/api/x", nil))
	proxy.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/api/x", nil))
	if seen != 1 {
		t.Errorf("transport saw %d request(s), want 1", seen)
	}
}

func TestRespTapIsApplied(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer target.Close()

	var tapped int
	p, err := New(&config.LocationsGroup{Enable: true, Rules: []config.LocationRule{
		{Paths: []string{"/api"}, Backend: target.URL},
	}}, nil, func(res *http.Response) error {
		tapped++
		if res.Body == nil {
			t.Error("modified response has no body")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	proxy, _ := p.Route(httptest.NewRequest(http.MethodGet, "/api/x", nil))
	rec := httptest.NewRecorder()
	proxy.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/x", nil))
	if tapped != 1 {
		t.Errorf("modify hook saw %d response(s), want 1", tapped)
	}
	if rec.Body.String() != `{"ok":true}` {
		t.Errorf("client body = %q, want the backend's body untouched", rec.Body.String())
	}
}

func TestNilPolicyIsNoOp(t *testing.T) {
	var p *Policy
	if proxy, backend := p.Route(httptest.NewRequest(http.MethodGet, "/x", nil)); proxy != nil || backend != "" {
		t.Fatal("nil policy routed a request")
	}
}
