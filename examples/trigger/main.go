// Command trigger starts a run of a pipeline and waits for it to end.
//
//	trigger [-input <json>] [-idempotency-key <key>] <namespace> <pipeline>
//
// CELLO_ORCHESTRATOR_URL names the orchestrator, and CELLO_TOKEN or CELLO_TOKEN_FILE the
// credentials. The idempotency key defaults to trigger-<unix seconds>; a repeated key returns the
// run the first call started. The exit status is 0 when the run succeeded, 1 when it did not or
// the call failed, and 2 for bad arguments.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/cellodotdev/cello-sdk-go/client"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stderr))
}

func run(args []string, stderr io.Writer) int {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	fs := flag.NewFlagSet("trigger", flag.ContinueOnError)
	fs.SetOutput(stderr)
	input := fs.String("input", "", "the run's input as JSON; empty sends none")
	key := fs.String("idempotency-key", "", "Idempotency-Key header; empty: trigger-<unix seconds>")
	fs.Usage = func() {
		fmt.Fprintln(stderr, "usage: trigger [-input <json>] [-idempotency-key <key>] <namespace> <pipeline>")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 2 {
		fs.Usage()
		return 2
	}
	opts := client.TriggerOptions{IdempotencyKey: *key}
	if opts.IdempotencyKey == "" {
		opts.IdempotencyKey = fmt.Sprintf("trigger-%d", time.Now().Unix())
	}
	if *input != "" {
		if !json.Valid([]byte(*input)) {
			fmt.Fprintln(stderr, "trigger: -input is not valid JSON")
			return 2
		}
		opts.Input = json.RawMessage(*input)
	}

	log := slog.New(slog.NewTextHandler(stderr, nil))
	c, err := client.New(client.Options{})
	if err != nil {
		log.Error("client failed", "error", err)
		return 1
	}
	started, created, err := c.TriggerRun(ctx, fs.Arg(0), fs.Arg(1), opts)
	if err != nil {
		log.Error("trigger failed", "error", err)
		return 1
	}
	if created {
		log.Info("run created", "run_id", started.ID)
	} else {
		log.Info("run exists", "run_id", started.ID)
	}
	done, err := c.WaitRun(ctx, started.ID, client.WaitOptions{})
	if err != nil {
		log.Error("wait failed", "run_id", started.ID, "error", err)
		return 1
	}
	log.Info("run ended", "run_id", done.ID, "state", done.State)
	if done.State != client.RunSucceeded {
		return 1
	}
	return 0
}
