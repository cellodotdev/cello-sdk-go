package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// The values of CONFORMANCE_FAULT. Each breaks one rule of the worker contract.
const (
	faultNoHeartbeat = "no-heartbeat" // never lets a heartbeat reach the orchestrator
	faultBadResult   = "bad-result"   // sends results with a field the protocol does not define instead of status
)

// installFault arms fault and returns the orchestrator URL the worker must use: upstream itself, or
// a reverse proxy on 127.0.0.1 in front of it that breaks the protocol exchange. An empty fault is a
// conformant worker; an unknown one is an error.
func installFault(fault, upstream string) (string, error) {
	switch fault {
	case "":
		return upstream, nil
	case faultNoHeartbeat:
		return startProxy(upstream, swallowHeartbeats)
	case faultBadResult:
		return startProxy(upstream, renameResultStatus)
	default:
		return "", fmt.Errorf("unknown CONFORMANCE_FAULT %q", fault)
	}
}

// swallowHeartbeats answers every heartbeat itself with an empty stop list. The orchestrator
// never hears from the worker, so it must release the worker's task as a lost delivery.
func swallowHeartbeats(w http.ResponseWriter, r *http.Request) bool {
	if r.Method != http.MethodPost || !strings.HasSuffix(r.URL.Path, "/heartbeat") {
		return false
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = io.WriteString(w, `{"stopTaskIds":[]}`)
	return true
}

// renameResultStatus forwards every result with its status field renamed to state. The
// orchestrator must refuse such a body with a 400, so the result scenario fails: it proves that
// the scenario looks at the results a worker sends, not only at the tasks it takes.
func renameResultStatus(_ http.ResponseWriter, r *http.Request) bool {
	if r.Method != http.MethodPost || !strings.HasSuffix(r.URL.Path, "/result") {
		return false
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return false
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		r.Body = io.NopCloser(bytes.NewReader(body)) // not ours to repair: forward what the worker sent
		return false
	}
	if status, ok := fields["status"]; ok {
		delete(fields, "status")
		fields["state"] = status
	}
	renamed, err := json.Marshal(fields)
	if err != nil {
		r.Body = io.NopCloser(bytes.NewReader(body))
		return false
	}
	r.Body = io.NopCloser(bytes.NewReader(renamed))
	r.ContentLength = int64(len(renamed))
	r.Header.Set("Content-Length", strconv.Itoa(len(renamed)))
	return false
}

// startProxy serves a reverse proxy to upstream on a free loopback port and returns its URL.
// intercept may answer a request itself (it returns true); everything else is forwarded.
func startProxy(upstream string, intercept func(http.ResponseWriter, *http.Request) bool) (string, error) {
	target, err := url.Parse(upstream)
	if err != nil || target.Host == "" {
		return "", fmt.Errorf("CELLO_ORCHESTRATOR_URL %q is not a URL", upstream)
	}
	rp := httputil.NewSingleHostReverseProxy(target) //nolint:gosec // the target is the worker's own CELLO_ORCHESTRATOR_URL
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		return "", fmt.Errorf("listen: %w", err)
	}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !intercept(w, r) {
			rp.ServeHTTP(w, r)
		}
	})
	srv := &http.Server{Handler: handler, ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = srv.Serve(ln) }()
	return "http://" + ln.Addr().String(), nil
}
