package cello

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
)

// CredentialSource supplies the bearer token sent with every request to the orchestrator.
// Token is called once per request, so a source can rotate its token.
type CredentialSource interface {
	Token(ctx context.Context) (string, error)
}

// NoCredentials is a source that sends no Authorization header whatever CELLO_TOKEN_FILE and
// CELLO_TOKEN say. Pass it to Options.Credentials to talk to an orchestrator that needs none from
// a process whose environment carries a token for something else.
type NoCredentials struct{}

// Token returns no token, which makes the transport send no Authorization header.
func (NoCredentials) Token(context.Context) (string, error) { return "", nil }

// redacted is what a StaticToken prints as, in logs, errors and fmt output.
const redacted = "REDACTED"

// StaticToken is a fixed token. It never prints its value: String, GoString, LogValue and
// MarshalText all return "REDACTED", so logging a token by mistake does not leak it.
type StaticToken string

// Token returns the token.
func (t StaticToken) Token(context.Context) (string, error) {
	if t == "" {
		return "", errors.New("cello: static token is empty")
	}
	return string(t), nil
}

// String returns "REDACTED".
func (StaticToken) String() string { return redacted }

// GoString returns "REDACTED".
func (StaticToken) GoString() string { return redacted }

// LogValue returns "REDACTED" for slog.
func (StaticToken) LogValue() slog.Value { return slog.StringValue(redacted) }

// MarshalText returns "REDACTED", which covers encoding/json and other text encoders.
func (StaticToken) MarshalText() ([]byte, error) { return []byte(redacted), nil }

// TokenFile returns a source that reads the token from path on every call and trims surrounding
// white space. Kubernetes rotates a projected ServiceAccount token in place, so reading per
// request picks up the new token without a restart.
func TokenFile(path string) CredentialSource { return tokenFile(path) }

type tokenFile string

func (f tokenFile) Token(context.Context) (string, error) {
	raw, err := os.ReadFile(string(f))
	if err != nil {
		return "", fmt.Errorf("cello: read token file: %w", err)
	}
	token := strings.TrimSpace(string(raw))
	if token == "" {
		return "", fmt.Errorf("cello: token file %s is empty", string(f))
	}
	return token, nil
}

// Environment variables CredentialsFromEnv reads: names, not credentials.
const (
	TokenFileEnv = "CELLO_TOKEN_FILE" //nolint:gosec // the name of an environment variable
	TokenEnv     = "CELLO_TOKEN"      //nolint:gosec // the name of an environment variable
)

// CredentialsFromEnv returns the source the environment configures: the file named by
// CELLO_TOKEN_FILE, else the token in CELLO_TOKEN, else nil, which sends no credentials. The
// error is for sources that can fail while being set up; the two above cannot.
func CredentialsFromEnv() (CredentialSource, error) {
	if path := os.Getenv(TokenFileEnv); path != "" {
		return TokenFile(path), nil
	}
	// An environment variable often carries a trailing newline from `echo` or a secret mount.
	if token := strings.TrimSpace(os.Getenv(TokenEnv)); token != "" {
		return StaticToken(token), nil
	}
	return nil, nil
}
