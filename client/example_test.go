package client_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"time"

	"github.com/cellodotdev/cello-sdk-go/client"
)

func ExampleClient_TriggerRun() {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			w.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(w, `{"id":"01990000-0000-7000-8000-000000000000","namespace":"cello-dev",`+
				`"pipeline":"customer-email","state":"running","stage":"fetch-template","stageIndex":0,`+
				`"stageCount":2,"failedTasks":0,"priority":0,"startedAt":"2026-12-05T12:00:00Z"}`)
			return
		}
		_, _ = io.WriteString(w, `{"id":"01990000-0000-7000-8000-000000000000","namespace":"cello-dev",`+
			`"pipeline":"customer-email","state":"succeeded","stage":"send-email","stageIndex":1,`+
			`"stageCount":2,"failedTasks":0,"priority":0,"startedAt":"2026-12-05T12:00:00Z","stages":[]}`)
	}))
	defer srv.Close()

	c, err := client.New(client.Options{BaseURL: srv.URL})
	if err != nil {
		fmt.Println(err)
		return
	}
	ctx := context.Background()

	run, created, err := c.TriggerRun(ctx, "cello-dev", "customer-email", client.TriggerOptions{
		Input:          map[string]string{"email": "ada@example.com"},
		IdempotencyKey: "welcome-ada-1",
	})
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println("started", run.ID, "created", created)

	done, err := c.WaitRun(ctx, run.ID, client.WaitOptions{Interval: time.Second})
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println("finished", done.State)

	// Output:
	// started 01990000-0000-7000-8000-000000000000 created true
	// finished succeeded
}
