package pipeline

import (
	"strings"
	"testing"
)

func TestValidateSchedule(t *testing.T) {
	cases := []struct {
		expr string
		want string // empty: valid; otherwise the error must contain this text
	}{
		{expr: "* * * * *"},
		{expr: "0 0 * * *"},
		{expr: "*/15 * * * *"},
		{expr: "0 9-17 * * 1-5"},
		{expr: "0 0 1,15 * *"},
		{expr: "30 4 * JAN,JUN SUN"},
		{expr: "0 0 ? * *"},
		{expr: "5/10 * * * *"},
		{expr: "0 */2 * * *"},
		{expr: "0 0 * * 0-6/2"},

		{expr: "", want: "5 space-separated fields"},
		{expr: "*/3 * * *", want: "5 space-separated fields"},
		{expr: "* * * * * *", want: "5 space-separated fields"},
		{expr: "@hourly", want: "is not allowed"},
		{expr: "@every 1h", want: "is not allowed"},
		{expr: "TZ=UTC * * * * *", want: "time zone"},
		{expr: "CRON_TZ=UTC * * * * *", want: "time zone"},
		{expr: "60 * * * *", want: `minute field: "60"`},
		{expr: "* 24 * * *", want: `hour field: "24"`},
		{expr: "* * 0 * *", want: `day of month field: "0"`},
		{expr: "* * * 13 *", want: `month field: "13"`},
		{expr: "* * * * 7", want: `day of week field: "7"`},
		{expr: "*/0 * * * *", want: `minute field: "*/0"`},
		{expr: "a * * * *", want: `minute field: "a"`},
		{expr: "* * * FOO *", want: `month field: "FOO"`},
		{expr: "1,,2 * * * *", want: `minute field: ""`},
		{expr: "5-1 * * * *", want: `minute field: "5-1"`},
		{expr: "*/5/2 * * * *", want: `minute field: "*/5/2"`},
	}
	for _, tc := range cases {
		t.Run(tc.expr, func(t *testing.T) {
			err := ValidateSchedule(tc.expr)
			if tc.want == "" {
				if err != nil {
					t.Fatalf("ValidateSchedule(%q) = %v, want nil", tc.expr, err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("ValidateSchedule(%q) = %v, want an error containing %q", tc.expr, err, tc.want)
			}
		})
	}
}
