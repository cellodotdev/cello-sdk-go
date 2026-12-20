package worker

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"
	"unicode/utf8"
)

type resultBody struct {
	Status            string          `json:"status"`
	Output            json.RawMessage `json:"output,omitempty"`
	OutputRef         string          `json:"outputRef,omitempty"`
	Error             *resultError    `json:"error,omitempty"`
	Retryable         *bool           `json:"retryable,omitempty"`
	RetryAfterSeconds *int            `json:"retryAfterSeconds,omitempty"`
	CountAttempt      *bool           `json:"countAttempt,omitempty"`
	PauseStage        bool            `json:"pauseStage,omitempty"`
}

type resultError struct {
	Message string `json:"message"`
}

// Features the orchestrator advertises at registration that change what a result may carry.
const (
	featureResultRetry = "result-retry"
	featureStagePause  = "stage-pause"
	featureStopList    = "stop-list"
	featureDrain       = "drain"
)

// outcomeSupport says which outcome fields the orchestrator accepts.
type outcomeSupport struct{ resultRetry, stagePause bool }

// downgrade records an outcome the orchestrator cannot take, reported as a plain failure.
type downgrade struct{ outcome, feature string }

// newResultBody maps a handler's outcome to the result the protocol expects. An outcome that the
// orchestrator did not advertise support for is reported as a plain failure instead, and listed
// in the returned downgrades.
func newResultBody(output any, handlerErr error, support outcomeSupport) (resultBody, []downgrade) {
	if handlerErr == nil {
		raw, err := json.Marshal(output)
		if err == nil {
			return resultBody{Status: "succeeded", Output: raw}, nil
		}
		// The encoder's text can quote the output; the type is enough to find the bug.
		handlerErr = fmt.Errorf("encode output: %T does not encode as JSON", output)
	}
	failed := resultBody{Status: "failed", Error: &resultError{Message: messageOf(handlerErr)}}

	var retry *RetryError
	if errors.As(handlerErr, &retry) {
		if !support.resultRetry {
			return failed, []downgrade{{"retry", featureResultRetry}}
		}
		return retryBody(handlerErr, retry, support)
	}
	var final nonRetryableError
	if errors.As(handlerErr, &final) {
		if !support.resultRetry {
			return failed, []downgrade{{"non_retryable", featureResultRetry}}
		}
		retryable := false
		failed.Retryable = &retryable
	}
	return failed, nil
}

func retryBody(handlerErr error, retry *RetryError, support outcomeSupport) (resultBody, []downgrade) {
	body := resultBody{Status: "retry", Error: &resultError{Message: messageOf(handlerErr)}}
	if retry.After > 0 {
		seconds := int((min(retry.After, maxRetryAfter) + time.Second - 1) / time.Second)
		body.RetryAfterSeconds = &seconds
	}
	if retry.Uncounted {
		counted := false
		body.CountAttempt = &counted
	}
	if !retry.PauseStage {
		return body, nil
	}
	if !support.stagePause {
		return body, []downgrade{{"pause_stage", featureStagePause}}
	}
	body.PauseStage = true
	return body, nil
}

// maxMessageBytes is how much of an error message the orchestrator keeps (task.error.message in
// the OpenAPI document); the rest of a longer one is dropped there, so it is not sent.
const maxMessageBytes = 4096

// messageOf is the error.message of a result, cut to maxMessageBytes. The protocol rejects a
// failed result with an empty message, so an error without text is described by its type instead.
func messageOf(err error) string {
	msg := err.Error()
	if msg == "" {
		return fmt.Sprintf("handler returned an error without a message (%T)", err)
	}
	return cutUTF8(msg, maxMessageBytes)
}

// cutUTF8 shortens s to at most n bytes without ending in the middle of a character.
func cutUTF8(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// encodedSize is the size of the JSON body the result is sent as.
func encodedSize(body resultBody) int64 {
	raw, err := json.Marshal(body)
	if err != nil {
		return 0 // a resultBody always encodes; the zero size lets the caller send it and see the failure
	}
	return int64(len(raw))
}

// fitMessage shortens the error message of a failed or retry result until its body is at most
// limit bytes, the cap the orchestrator puts on request bodies: a result over the cap would be
// refused with a 413 and the task would be given up as lost instead of failed.
func fitMessage(body resultBody, limit int64) resultBody {
	if body.Error == nil {
		return body
	}
	message := body.Error.Message
	for size := encodedSize(body); size > limit && message != ""; size = encodedSize(body) {
		cut := int(min(size-limit, int64(len(message))))
		message = cutUTF8(message, len(message)-cut)
		body.Error = &resultError{Message: message}
	}
	if body.Error.Message == "" && body.Status == "failed" {
		body.Error.Message = "message truncated"
	}
	return body
}
