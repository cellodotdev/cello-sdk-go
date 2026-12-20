// Package httpapi is the HTTP transport the worker runtime and the client share.
package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	cello "github.com/cellodotdev/cello-sdk-go"
)

// maxErrorBody bounds how much of an error response is read.
const maxErrorBody = 64 << 10

// Client sends requests to one orchestrator.
type Client struct {
	BaseURL     string // no trailing slash
	HTTP        *http.Client
	Credentials cello.CredentialSource // nil: no Authorization header
}

// Request is one call.
type Request struct {
	Method, Path string // Path starts with "/" and may carry a query
	Timeout      time.Duration
	Header       http.Header
	Body         []byte // nil: no body
	ContentType  string
}

// ParseBaseURL validates an orchestrator URL and trims a trailing slash.
func ParseBaseURL(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("parse %q: %w", raw, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return "", fmt.Errorf("%q: scheme must be http or https", raw)
	}
	if u.Host == "" {
		return "", fmt.Errorf("%q: host is empty", raw)
	}
	return strings.TrimRight(raw, "/"), nil
}

// ResolveCredentials turns the Credentials option of a worker or client into the source the
// transport uses: nil reads the environment, cello.NoCredentials sends nothing, anything else is
// used as given. A nil result means no Authorization header.
func ResolveCredentials(src cello.CredentialSource) (cello.CredentialSource, error) {
	switch src.(type) {
	case nil:
		return cello.CredentialsFromEnv()
	case cello.NoCredentials:
		return nil, nil
	}
	return src, nil
}

// Do sends r and passes the body of a 2xx response to read, which may be nil. It returns the
// response status. A non-2xx response is a *cello.Error carrying the protocol code and text; a
// transport failure, or a failed read of a 2xx body, is a *cello.Error with Status 0. A failure of
// the credential source is a plain error and no request is sent. When ctx
// has ended the error wraps ctx.Err() instead, so a cancelled call never looks retryable.
func (c *Client) Do(ctx context.Context, r Request, read func(io.Reader) error) (int, error) {
	status, err := c.do(ctx, r, read)
	if err == nil {
		return status, nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return status, fmt.Errorf("%s %s: %w", r.Method, r.Path, ctxErr)
	}
	return status, err
}

func (c *Client) do(ctx context.Context, r Request, read func(io.Reader) error) (int, error) {
	var body io.Reader
	if r.Body != nil {
		body = bytes.NewReader(r.Body)
	}
	if r.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, r.Timeout)
		defer cancel()
	}
	req, err := http.NewRequestWithContext(ctx, r.Method, c.BaseURL+r.Path, body)
	if err != nil {
		return 0, fmt.Errorf("build request %s %s: %w", r.Method, r.Path, err)
	}
	for k, v := range r.Header {
		req.Header[k] = v
	}
	if c.Credentials != nil {
		// A credential failure is not an orchestrator error: it must not look retryable, and no request is sent.
		token, err := c.Credentials.Token(ctx)
		if err != nil {
			return 0, fmt.Errorf("credentials for %s %s: %w", r.Method, r.Path, err)
		}
		if !ValidHeaderValue(token) {
			// Rejected here, not by net/http: its error would count as a transport failure and be retried.
			return 0, fmt.Errorf("credentials for %s %s: the token contains characters that cannot be sent in a header", r.Method, r.Path)
		}
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if r.ContentType != "" {
		req.Header.Set("Content-Type", r.ContentType)
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return 0, &cello.Error{Err: fmt.Errorf("%s %s: %w", r.Method, r.Path, err)}
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		e := &cello.Error{Status: resp.StatusCode, RetryAfter: retryAfter(resp.Header)}
		var payload struct {
			Code  string `json:"code"`
			Error string `json:"error"`
		}
		if json.NewDecoder(io.LimitReader(resp.Body, maxErrorBody)).Decode(&payload) == nil {
			e.Code, e.Message = payload.Code, payload.Error
		}
		return resp.StatusCode, e
	}
	if read == nil {
		return resp.StatusCode, nil
	}
	if err := read(resp.Body); err != nil {
		return resp.StatusCode, &cello.Error{Err: fmt.Errorf("%s %s: read response: %w", r.Method, r.Path, err)}
	}
	return resp.StatusCode, nil
}

// retryAfter reads Retry-After as a whole number of seconds. The orchestrator sends nothing
// else; an empty, signed, HTTP-date or overflowing value counts as absent, and so does zero.
func retryAfter(h http.Header) time.Duration {
	n, err := strconv.ParseUint(strings.TrimSpace(h.Get("Retry-After")), 10, 32)
	if err != nil {
		return 0
	}
	return time.Duration(n) * time.Second
}

// ValidHeaderValue reports whether s can be a header field value: no control characters except tab.
func ValidHeaderValue(s string) bool {
	for _, r := range s {
		if (r < 0x20 && r != '\t') || r == 0x7f {
			return false
		}
	}
	return true
}

// JSON sends in (when not nil) as a JSON body and decodes a 2xx body into out (when not nil).
func (c *Client) JSON(ctx context.Context, method, path string, timeout time.Duration, in, out any) error {
	req := Request{Method: method, Path: path, Timeout: timeout}
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return fmt.Errorf("encode request %s %s: %w", method, path, err)
		}
		req.Body, req.ContentType = b, "application/json"
	}
	var read func(io.Reader) error
	if out != nil {
		read = DecodeInto(out)
	}
	_, err := c.Do(ctx, req, read)
	return err
}

// DecodeInto returns a body reader that decodes one JSON value into out.
func DecodeInto(out any) func(io.Reader) error {
	return func(r io.Reader) error {
		return json.NewDecoder(r).Decode(out)
	}
}
