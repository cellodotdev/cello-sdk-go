package client

import (
	"strings"
	"testing"
)

func TestOperationExpand(t *testing.T) {
	tests := []struct {
		name   string
		op     operation
		params []string
		want   string
	}{
		{"no parameters", opListPipelines, nil, "/v1/pipelines"},
		{"two parameters", opGetPipeline, []string{"shop", "checkout"}, "/v1/pipelines/shop/checkout"},
		{"parameter then suffix", opTriggerRun, []string{"shop", "checkout"}, "/v1/pipelines/shop/checkout/runs"},
		{"escaped", opGetRun, []string{"a/b?c"}, "/v1/runs/a%2Fb%3Fc"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.op.expand(tt.params...); got != tt.want {
				t.Fatalf("expand = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestOperationExpandPanicsOnWrongParameterCount(t *testing.T) {
	for _, params := range [][]string{nil, {"a", "b"}} {
		func() {
			defer func() {
				got, _ := recover().(string)
				if !strings.Contains(got, "getRun: wants 1 path parameters") {
					t.Fatalf("panic = %q, want the parameter count reported", got)
				}
			}()
			opGetRun.expand(params...)
		}()
	}
}
