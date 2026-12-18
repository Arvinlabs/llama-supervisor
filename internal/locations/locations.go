// Package locations is a routing split of the normal proxying: the configured
// path prefixes are routed to dedicated backends, each group carrying its own
// custom header values applied to every outbound request. The split happens
// inside the proxy's request routing: a matched request keeps the inbound
// handling (auth, access log) but goes to its rule's reverse proxy instead of
// the local backend or the cloud (no idle trackers, probes or lazy start).
package locations

import (
	"fmt"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"sort"
	"strings"

	"github.com/Arvinlabs/llama-supervisor/internal/config"
)

// Rule is one compiled location rule: the path prefixes, the target backend
// and the group's custom headers, with the reverse proxy serving them
type Rule struct {
	prefixes []string          // the rule's path prefixes (longest first within the rule)
	backend  string            // the target base URL (trailing slash trimmed), for logging
	headers  map[string]string // the custom outbound header values
	proxy    *httputil.ReverseProxy
}

// Policy routes requests whose path matches a rule's prefix to that rule's
// backend; rules are kept sorted by longest prefix first so the most specific
// rule wins
type Policy struct {
	rules []Rule
}

// New compiles the location rules: validates the backends, builds one reverse
// proxy per rule and sorts the rules by longest prefix. transport, when
// non-nil, is set on every rule's proxy (the caller passes the outbound-tap
// transport when the debug dump is enabled, so location outbound requests are
// dumped like the local and cloud ones); modify, when non-nil, is set as every
// rule's proxy ModifyResponse (the caller passes the shared response wrapper:
// the client-disconnect abort plus the debug response dump)
func New(g *config.LocationsGroup, transport http.RoundTripper, modify func(*http.Response) error) (*Policy, error) {
	if g == nil || !g.Enabled() {
		return nil, nil
	}
	p := &Policy{}
	for i, lr := range g.Rules {
		u, err := url.Parse(strings.TrimRight(lr.Backend, "/"))
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return nil, fmt.Errorf("locations rules[%d].backend %q is not a valid http(s) URL", i, lr.Backend)
		}
		backend := u.String()
		headers := lr.Headers
		r := Rule{
			prefixes: append([]string(nil), lr.Paths...),
			backend:  backend,
			headers:  headers,
		}
		sort.Sort(sort.Reverse(sort.StringSlice(r.prefixes)))
		r.proxy = &httputil.ReverseProxy{
			Rewrite: func(pr *httputil.ProxyRequest) {
				pr.SetURL(u)
				// the group's custom headers override whatever the client sent
				for k, v := range headers {
					pr.Out.Header.Set(k, v)
				}
			},
			// FlushInterval=0: flush after every Write so SSE/streaming output
			// reaches the client unbuffered
			FlushInterval: 0,
			ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
				if cerr := r.Context().Err(); cerr != nil {
					log.Printf("[locations] client disconnected, backend aborted: %s %s (%v)", r.Method, r.URL.Path, err)
				} else {
					log.Printf("[locations] %s %s -> %s: %v", r.Method, r.URL.Path, backend, err)
				}
				http.Error(w, "location backend unavailable", http.StatusBadGateway)
			},
		}
		if transport != nil {
			r.proxy.Transport = transport
		}
		if modify != nil {
			r.proxy.ModifyResponse = modify
		}
		p.rules = append(p.rules, r)
	}
	// longest prefix first across all rules: the most specific rule wins
	sort.SliceStable(p.rules, func(a, b int) bool {
		return len(p.rules[a].prefixes[0]) > len(p.rules[b].prefixes[0])
	})
	return p, nil
}

// Route reports the reverse proxy serving the request's path and the target
// backend (for the access log); a nil proxy means no rule matched and the
// request stays on the normal local/cloud routing
func (p *Policy) Route(r *http.Request) (*httputil.ReverseProxy, string) {
	if p == nil {
		return nil, ""
	}
	rule := p.match(r.URL.Path)
	if rule == nil {
		return nil, ""
	}
	return rule.proxy, rule.backend
}

// match returns the rule whose longest prefix matches the path, or nil
func (p *Policy) match(path string) *Rule {
	for i := range p.rules {
		for _, pre := range p.rules[i].prefixes {
			if strings.HasPrefix(path, pre) {
				return &p.rules[i]
			}
		}
	}
	return nil
}
