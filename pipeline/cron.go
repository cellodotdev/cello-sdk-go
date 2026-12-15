package pipeline

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// cronField is one of the five fields of a standard cron expression. Its bounds
// and names match robfig/cron's standard parser, which cello uses.
type cronField struct {
	name  string
	min   int
	max   int
	names string // comma-separated, in value order; empty when numbers only
	first int    // value of the first name
}

var cronFields = [5]cronField{
	{name: "minute", min: 0, max: 59},
	{name: "hour", min: 0, max: 23},
	{name: "day of month", min: 1, max: 31},
	{name: "month", min: 1, max: 12, names: "JAN,FEB,MAR,APR,MAY,JUN,JUL,AUG,SEP,OCT,NOV,DEC", first: 1},
	{name: "day of week", min: 0, max: 6, names: "SUN,MON,TUE,WED,THU,FRI,SAT", first: 0},
}

// ValidateSchedule accepts five space-separated cron fields: minute, hour, day of
// month, month and day of week. Each field is a comma list of items: *, ?, n, a-b,
// optionally with /step after *, n or a-b. Names (JAN, MON, ...) are case
// insensitive. Descriptors such as @hourly and time zone prefixes are rejected:
// the schedule must mean the same thing wherever the manifest is applied, and
// the schedule is always UTC.
func ValidateSchedule(expr string) error {
	if strings.HasPrefix(expr, "@") {
		return fmt.Errorf("cron: descriptor %q is not allowed; write the five fields", expr)
	}
	if strings.HasPrefix(expr, "TZ=") || strings.HasPrefix(expr, "CRON_TZ=") {
		return errors.New("cron: time zone prefixes are not allowed; schedules are UTC")
	}
	fields := strings.Split(expr, " ")
	if len(fields) != len(cronFields) {
		return fmt.Errorf("cron: want %d space-separated fields, got %d", len(cronFields), len(fields))
	}
	for i, f := range cronFields {
		if err := f.check(fields[i]); err != nil {
			return err
		}
	}
	return nil
}

// check validates one field, returning an error that names the field and the
// offending item.
func (f cronField) check(field string) error {
	for _, item := range strings.Split(field, ",") {
		if problem := f.item(item); problem != "" {
			return fmt.Errorf("cron: %s field: %q %s", f.name, item, problem)
		}
	}
	return nil
}

// item validates one comma-separated item and returns the problem, or "" when it is
// valid.
func (f cronField) item(item string) string {
	rng, step, hasStep := strings.Cut(item, "/")
	if hasStep && !isPositiveNumber(step) {
		return "has an invalid step"
	}
	if rng == "*" || rng == "?" {
		return ""
	}
	lo, hi, isRange := strings.Cut(rng, "-")
	start, problem := f.value(lo)
	if problem != "" {
		return problem
	}
	end := start
	switch {
	case isRange:
		v, problem := f.value(hi)
		if problem != "" {
			return problem
		}
		end = v
	case hasStep:
		// "n/step" means "n-max/step", as in robfig/cron.
		end = f.max
	}
	if start > end {
		return "runs backwards"
	}
	return ""
}

// value parses a number or name within the field's bounds and returns the problem,
// or "" when it is valid.
func (f cronField) value(s string) (int, string) {
	n, ok := f.number(s)
	if !ok {
		return 0, "is neither a number nor a name"
	}
	if n < f.min || n > f.max {
		return 0, fmt.Sprintf("is outside %d to %d", f.min, f.max)
	}
	return n, ""
}

func (f cronField) number(s string) (int, bool) {
	if isDigits(s) {
		n, err := strconv.Atoi(s)
		return n, err == nil
	}
	if f.names == "" {
		return 0, false
	}
	for i, name := range strings.Split(f.names, ",") {
		if strings.EqualFold(name, s) {
			return f.first + i, true
		}
	}
	return 0, false
}

func isDigits(s string) bool {
	return s != "" && strings.Trim(s, "0123456789") == ""
}

func isPositiveNumber(s string) bool {
	if !isDigits(s) {
		return false
	}
	n, err := strconv.Atoi(s)
	return err == nil && n >= 1
}
