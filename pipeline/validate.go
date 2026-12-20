package pipeline

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/cellodotdev/cello-sdk-go/internal/dnsname"
)

// The bounds below are the CRD's markers in api/v1alpha1/pipeline_types.go.
const (
	maxStages      = 64
	maxBatchSize   = 10000
	maxAttempts    = 100
	maxPercent     = 100
	maxCapacity    = 1024
	maxDurationLen = 32
)

// Validate reports every rule the pipeline breaks, joined into one error. Nil means
// the manifest satisfies the Pipeline schema and its CEL rules.
func (p Pipeline) Validate() error {
	v := &violations{pipeline: p.Name}
	v.metadata(p)
	v.spec(p)
	return v.err()
}

// Warnings lists the deprecations in p, each as "pipeline: <name>: <manifest path>: <message>".
// They do not affect Validate: a pipeline with warnings is still valid.
func (p Pipeline) Warnings() []string {
	var out []string
	for i, s := range p.Stages {
		if s.FanOut == PerAvailableWorker {
			out = append(out, fmt.Sprintf("pipeline: %s: spec.stages[%d].fanOut: PerAvailableWorker is deprecated; use PerItem with maxParallel", p.Name, i))
		}
	}
	return out
}

// violations collects rule breaks with their manifest field paths.
type violations struct {
	pipeline string
	errs     []error
}

func (v *violations) add(path, format string, args ...any) {
	v.errs = append(v.errs, fmt.Errorf("pipeline: %s: %s: %s", v.pipeline, path, fmt.Sprintf(format, args...)))
}

func (v *violations) err() error { return errors.Join(v.errs...) }

func (v *violations) metadata(p Pipeline) {
	switch {
	case p.Name == "":
		v.add("metadata.name", "is required")
	case !dnsname.IsSubdomain(p.Name):
		v.add("metadata.name", "%q is not a DNS-1123 subdomain of at most %d characters", p.Name, dnsname.MaxSubdomain)
	}
	if p.Namespace != "" && !dnsname.IsLabel(p.Namespace) {
		v.add("metadata.namespace", "%q is not a DNS-1123 label", p.Namespace)
	}
	v.labels("metadata.labels", p.Labels)
	for _, key := range sortedKeys(p.Annotations) {
		if !isQualifiedName(key) {
			v.add("metadata.annotations["+key+"]", "the key is not a Kubernetes qualified name")
		}
	}
}

// labels checks the keys and values of a label map.
func (v *violations) labels(path string, m map[string]string) {
	for _, key := range sortedKeys(m) {
		at := path + "[" + key + "]"
		if !isQualifiedName(key) {
			v.add(at, "the key is not a Kubernetes qualified name (optional DNS subdomain prefix and \"/\", then at most %d letters, digits, '-', '_' or '.', starting and ending alphanumeric)", maxLabelPart)
		}
		if !isLabelValue(m[key]) {
			v.add(at, "%q is not a label value (empty, or at most %d letters, digits, '-', '_' or '.', starting and ending alphanumeric)", m[key], maxLabelPart)
		}
	}
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

func (v *violations) spec(p Pipeline) {
	if p.Schedule != "" {
		if err := ValidateSchedule(p.Schedule); err != nil {
			v.add("spec.schedule", "%s", err)
		}
	}
	switch p.ConcurrencyPolicy {
	case "", Forbid, Allow:
	default:
		v.add("spec.concurrencyPolicy", "%q is not Forbid or Allow", p.ConcurrencyPolicy)
	}
	v.optionalDuration("spec.runTimeout", p.RunTimeout)
	if p.HistoryLimit != nil {
		v.historyLimit("spec.historyLimit", *p.HistoryLimit)
	}
	v.stages(p.Stages)
}

func (v *violations) historyLimit(path string, h HistoryLimit) {
	if h.Succeeded == nil && h.Failed == nil {
		v.add(path, "sets neither succeeded nor failed")
	}
	if h.Succeeded != nil && *h.Succeeded < 0 {
		v.add(path+".succeeded", "must be 0 or more, is %d", *h.Succeeded)
	}
	if h.Failed != nil && *h.Failed < 0 {
		v.add(path+".failed", "must be 0 or more, is %d", *h.Failed)
	}
}

func (v *violations) stages(stages []Stage) {
	if n := len(stages); n < 1 || n > maxStages {
		v.add("spec.stages", "needs 1 to %d stages, has %d", maxStages, n)
	}
	seen := make(map[string]bool, len(stages))
	for i, s := range stages {
		path := fmt.Sprintf("spec.stages[%d]", i)
		if seen[s.Name] {
			v.add(path+".name", "duplicates stage %q", s.Name)
		}
		seen[s.Name] = true
		if i == 0 && s.FanOut != "" {
			v.add(path+".fanOut", "the first stage cannot fan out")
		}
		v.stage(path, s)
	}
}

func (v *violations) stage(path string, s Stage) {
	if !dnsname.IsLabel(s.Name) {
		v.add(path+".name", "%q must match %s and be at most %d characters", s.Name, dnsname.LabelPattern(), dnsname.MaxLabel)
	}
	if s.Image == "" {
		v.add(path+".image", "is required")
	}
	v.fanOut(path, s)
	v.failurePolicy(path, s)
	if s.MaxParallel != 0 && s.MaxParallel < 1 {
		v.add(path+".maxParallel", "must be 1 or more, is %d", s.MaxParallel)
	}
	if s.Retry != nil {
		v.retry(path+".retry", *s.Retry)
	}
	if s.RateLimit != nil {
		v.rateLimit(path+".rateLimit", *s.RateLimit)
	}
	v.optionalDuration(path+".timeout", s.Timeout)
	if s.Worker != nil {
		v.worker(path+".worker", *s.Worker)
		if s.Worker.Mode == Job && s.MaxParallel == 0 {
			v.add(path+".maxParallel", "is required with worker mode Job")
		}
	}
}

func (v *violations) fanOut(path string, s Stage) {
	switch s.FanOut {
	case "", PerItem, PerAvailableWorker:
	default:
		v.add(path+".fanOut", "%q is not PerItem or PerAvailableWorker", s.FanOut)
	}
	if s.BatchSize != 0 {
		if s.BatchSize < 1 || s.BatchSize > maxBatchSize {
			v.add(path+".batchSize", "must be 1 to %d, is %d", maxBatchSize, s.BatchSize)
		}
		if s.FanOut != PerItem {
			v.add(path+".batchSize", "is only allowed with fanOut PerItem")
		}
	}
}

func (v *violations) failurePolicy(path string, s Stage) {
	switch s.FailurePolicy {
	case "", FailFast:
	case Continue:
		if s.FanOut == "" {
			v.add(path+".failurePolicy", "Continue is only allowed on a stage with fanOut")
		}
	default:
		v.add(path+".failurePolicy", "%q is not FailFast or Continue", s.FailurePolicy)
	}
	if s.MaxFailedPercent != nil {
		if *s.MaxFailedPercent < 0 || *s.MaxFailedPercent > maxPercent {
			v.add(path+".maxFailedPercent", "must be 0 to %d, is %d", maxPercent, *s.MaxFailedPercent)
		}
		if s.FailurePolicy != Continue {
			v.add(path+".maxFailedPercent", "is only allowed with failurePolicy Continue")
		}
	}
}

func (v *violations) retry(path string, r Retry) {
	if r.MaxAttempts < 1 || r.MaxAttempts > maxAttempts {
		v.add(path+".maxAttempts", "must be 1 to %d, is %d", maxAttempts, r.MaxAttempts)
	}
	if r.Backoff != nil {
		v.backoff(path+".backoff", *r.Backoff)
	}
}

func (v *violations) backoff(path string, b Backoff) {
	switch b.Type {
	case Fixed, Exponential:
	default:
		v.add(path+".type", "%q is not Fixed or Exponential", b.Type)
	}
	v.requiredDuration(path+".initial", b.Initial)
	if b.Max == 0 {
		return
	}
	if b.Type != Exponential {
		v.add(path+".max", "is only allowed with type Exponential")
	}
	v.duration(path+".max", b.Max)
	if b.Initial != 0 && b.Max < b.Initial {
		v.add(path+".max", "must be at least initial")
	}
}

func (v *violations) rateLimit(path string, r RateLimit) {
	if (r.Max != 0) != (r.Period != 0) {
		v.add(path, "max and period are set together")
	}
	if r.Max == 0 && r.Pause == nil {
		v.add(path, "sets max and period, or pause")
	}
	if r.Max != 0 && r.Max < 1 {
		v.add(path+".max", "must be 1 or more, is %d", r.Max)
	}
	v.optionalDuration(path+".period", r.Period)
	if r.Pause != nil {
		v.pause(path+".pause", *r.Pause)
	}
}

func (v *violations) pause(path string, p RateLimitPause) {
	v.requiredDuration(path+".initial", p.Initial)
	v.requiredDuration(path+".max", p.Max)
	if p.Initial != 0 && p.Max != 0 && p.Max < p.Initial {
		v.add(path, "max must be at least initial")
	}
}

func (v *violations) worker(path string, w Worker) {
	job := w.Mode == Job
	switch w.Mode {
	case "", Deployment, Job:
	default:
		v.add(path+".mode", "%q is not Deployment or Job", w.Mode)
	}
	switch {
	case w.Replicas == nil && !job:
		v.add(path+".replicas", "is required with mode Deployment")
	case w.Replicas != nil && job:
		v.add(path+".replicas", "is not allowed with mode Job")
	case w.Replicas != nil:
		r := *w.Replicas
		if r.Min < 0 {
			v.add(path+".replicas.min", "must be 0 or more, is %d", r.Min)
		}
		if r.Max < 1 {
			v.add(path+".replicas.max", "must be 1 or more, is %d", r.Max)
		}
		if r.Min > r.Max {
			v.add(path+".replicas", "min %d is greater than max %d", r.Min, r.Max)
		}
	}
	switch {
	case job && w.Capacity != 0 && w.Capacity != 1:
		v.add(path+".capacity", "must be 1 with mode Job")
	case w.Capacity != 0 && (w.Capacity < 1 || w.Capacity > maxCapacity):
		v.add(path+".capacity", "must be 1 to %d, is %d", maxCapacity, w.Capacity)
	}
	if w.ServiceAccountName != "" {
		v.sourceName(path+".serviceAccountName", w.ServiceAccountName)
	}
	if g := w.TerminationGracePeriodSeconds; g != nil && *g < 0 {
		v.add(path+".terminationGracePeriodSeconds", "must be 0 or more, is %d", *g)
	}
	v.labels(path+".podLabels", w.PodLabels)
	for _, key := range sortedKeys(w.PodAnnotations) {
		if !isQualifiedName(key) {
			v.add(path+".podAnnotations["+key+"]", "the key is not a Kubernetes qualified name")
		}
	}
	for i, name := range w.ImagePullSecrets {
		if !dnsname.IsSubdomain(name) {
			v.add(fmt.Sprintf("%s.imagePullSecrets[%d].name", path, i), "%q is not a DNS-1123 subdomain of at most %d characters", name, dnsname.MaxSubdomain)
		}
	}
	for i, e := range w.Env {
		v.envVar(fmt.Sprintf("%s.env[%d]", path, i), e)
	}
	for i, e := range w.EnvFrom {
		v.envFrom(fmt.Sprintf("%s.envFrom[%d]", path, i), e)
	}
}

// envSourceNames lists the sources of EnvVarSource in the manifest's spelling.
const envSourceNames = "secretKeyRef, configMapKeyRef, fieldRef, resourceFieldRef and fileKeyRef"

// reservedEnvPrefix starts the names of the variables the orchestrator sets on
// managed workers; its values win over worker.env.
const reservedEnvPrefix = "CELLO_"

// configKey is the grammar of Secret and ConfigMap keys.
var configKey = regexp.MustCompile(`^[-._a-zA-Z0-9]+$`)

// envName checks a variable name or an envFrom prefix; callers decide whether empty is allowed.
func (v *violations) envName(path, s string) {
	for i := range len(s) {
		if s[i] < 0x20 || s[i] > 0x7e || s[i] == '=' {
			v.add(path, "%q must be printable ASCII without '='", s)
			break
		}
	}
	if strings.HasPrefix(s, reservedEnvPrefix) {
		v.add(path, "%q starts with CELLO_, which is reserved for the variables the orchestrator sets", s)
	}
}

func (v *violations) envVar(path string, e EnvVar) {
	if e.Name == "" {
		v.add(path+".name", "is required")
	} else {
		v.envName(path+".name", e.Name)
	}
	if e.ValueFrom == nil {
		return
	}
	if e.Value != "" {
		v.add(path+".valueFrom", "is not allowed when value is set")
	}
	v.valueFrom(path+".valueFrom", *e.ValueFrom)
}

func (v *violations) valueFrom(path string, s EnvVarSource) {
	set := 0
	if s.SecretKeyRef != nil {
		set++
	}
	if s.ConfigMapKeyRef != nil {
		set++
	}
	if s.FieldRef != nil {
		set++
	}
	if s.ResourceFieldRef != nil {
		set++
	}
	if s.FileKeyRef != nil {
		set++
	}
	switch {
	case set == 0:
		v.add(path, "sets none of %s", envSourceNames)
	case set > 1:
		v.add(path, "sets more than one of %s", envSourceNames)
	}
	if s.SecretKeyRef != nil {
		v.keyRef(path+".secretKeyRef", *s.SecretKeyRef)
	}
	if s.ConfigMapKeyRef != nil {
		v.keyRef(path+".configMapKeyRef", *s.ConfigMapKeyRef)
	}
	if s.FieldRef != nil {
		v.fieldRef(path+".fieldRef", *s.FieldRef)
	}
	if s.ResourceFieldRef != nil {
		v.resourceFieldRef(path+".resourceFieldRef", *s.ResourceFieldRef)
	}
	if s.FileKeyRef != nil {
		v.fileKeyRef(path+".fileKeyRef", *s.FileKeyRef)
	}
}

func (v *violations) fileKeyRef(path string, f FileKeyRef) {
	for _, field := range []struct{ name, value string }{{"key", f.Key}, {"path", f.Path}, {"volumeName", f.VolumeName}} {
		if field.value == "" {
			v.add(path+"."+field.name, "is required")
		}
	}
}

func (v *violations) keyRef(path string, k KeyRef) {
	v.sourceName(path+".name", k.Name)
	switch {
	case k.Key == "":
		v.add(path+".key", "is required")
	case !isConfigKey(k.Key):
		v.add(path+".key", "%q is not a Secret or ConfigMap key (at most %d letters, digits, '-', '_' or '.'; not \".\" and not starting with \"..\")", k.Key, dnsname.MaxSubdomain)
	}
}

func (v *violations) sourceName(path, name string) {
	if !dnsname.IsSubdomain(name) {
		v.add(path, "%q is not a DNS-1123 subdomain of at most %d characters", name, dnsname.MaxSubdomain)
	}
}

func (v *violations) fieldRef(path string, f FieldRef) {
	switch {
	case f.FieldPath == "":
		v.add(path+".fieldPath", "is required")
	case !isEnvFieldPath(f.FieldPath):
		v.add(path+".fieldPath", "%q is not a supported pod field: metadata.name, metadata.namespace, metadata.uid, spec.nodeName, spec.serviceAccountName, status.hostIP, status.hostIPs, status.podIP, status.podIPs, metadata.labels['<key>'] or metadata.annotations['<key>'] with a qualified-name key", f.FieldPath)
	}
}

func (v *violations) resourceFieldRef(path string, r ResourceFieldRef) {
	switch {
	case r.Resource == "":
		v.add(path+".resource", "is required")
		return
	case !isEnvResource(r.Resource):
		v.add(path+".resource", "%q is not one of limits.cpu, limits.memory, limits.ephemeral-storage, requests.cpu, requests.memory, requests.ephemeral-storage, limits.hugepages-<size> or requests.hugepages-<size>", r.Resource)
		return
	}
	if r.Divisor == "" {
		return
	}
	if r.Resource == "limits.cpu" || r.Resource == "requests.cpu" {
		if !isCPUDivisor(r.Divisor) {
			v.add(path+".divisor", "%q is not supported with %s; use 1m or 1", r.Divisor, r.Resource)
		}
		return
	}
	if !isByteDivisor(r.Divisor) {
		v.add(path+".divisor", "%q is not supported with %s; use 1, 1k, 1M, 1G, 1T, 1P, 1E, 1Ki, 1Mi, 1Gi, 1Ti, 1Pi or 1Ei", r.Divisor, r.Resource)
	}
}

func (v *violations) envFrom(path string, e EnvFromSource) {
	if e.Prefix != "" {
		v.envName(path+".prefix", e.Prefix)
	}
	switch {
	case e.SecretRef == nil && e.ConfigMapRef == nil:
		v.add(path, "sets neither secretRef nor configMapRef")
	case e.SecretRef != nil && e.ConfigMapRef != nil:
		v.add(path, "sets both secretRef and configMapRef")
	}
	if e.SecretRef != nil {
		v.sourceName(path+".secretRef.name", e.SecretRef.Name)
	}
	if e.ConfigMapRef != nil {
		v.sourceName(path+".configMapRef.name", e.ConfigMapRef.Name)
	}
}

// isConfigKey applies the Kubernetes rule for Secret and ConfigMap keys.
func isConfigKey(s string) bool {
	return len(s) <= dnsname.MaxSubdomain && configKey.MatchString(s) && s != "." && !strings.HasPrefix(s, "..")
}

// isEnvFieldPath reports whether p is a downward API field usable in an environment variable.
func isEnvFieldPath(p string) bool {
	switch p {
	case "metadata.name", "metadata.namespace", "metadata.uid", "spec.nodeName", "spec.serviceAccountName",
		"status.hostIP", "status.hostIPs", "status.podIP", "status.podIPs":
		return true
	}
	rest, ok := strings.CutSuffix(p, "']")
	if !ok {
		return false
	}
	field, key, ok := strings.Cut(rest, "['")
	if !ok {
		return false
	}
	switch field {
	case "metadata.labels":
		return isQualifiedName(key)
	case "metadata.annotations":
		// Kubernetes lowercases annotation keys before checking them.
		return isQualifiedName(strings.ToLower(key))
	}
	return false
}

func isEnvResource(r string) bool {
	switch r {
	case "limits.cpu", "limits.memory", "limits.ephemeral-storage",
		"requests.cpu", "requests.memory", "requests.ephemeral-storage":
		return true
	}
	return strings.HasPrefix(r, "limits.hugepages-") || strings.HasPrefix(r, "requests.hugepages-")
}

func isCPUDivisor(d string) bool {
	return d == "1m" || d == "1"
}

func isByteDivisor(d string) bool {
	switch d {
	case "1", "1k", "1M", "1G", "1T", "1P", "1E", "1Ki", "1Mi", "1Gi", "1Ti", "1Pi", "1Ei":
		return true
	}
	return false
}

// optionalDuration checks d when it is set; zero means the field is left out.
func (v *violations) optionalDuration(path string, d time.Duration) {
	if d != 0 {
		v.duration(path, d)
	}
}

func (v *violations) requiredDuration(path string, d time.Duration) {
	if d == 0 {
		v.add(path, "is required")
		return
	}
	v.duration(path, d)
}

// duration applies the CRD's Duration rules: at least one second and at most
// 32 characters once rendered.
func (v *violations) duration(path string, d time.Duration) {
	if d < time.Second {
		v.add(path, "must be at least 1s, is %s", d)
		return
	}
	if n := len(d.String()); n > maxDurationLen {
		v.add(path, "renders to %d characters; the limit is %d", n, maxDurationLen)
	}
}

// maxLabelPart is the longest label value and the longest name part of a label or annotation key.
const maxLabelPart = 63

var labelName = regexp.MustCompile(`^[A-Za-z0-9]([-A-Za-z0-9_.]*[A-Za-z0-9])?$`)

// isLabelValue applies the Kubernetes label value rule: empty, or a name of at most 63 characters.
func isLabelValue(s string) bool {
	return s == "" || (len(s) <= maxLabelPart && labelName.MatchString(s))
}

// isQualifiedName applies the Kubernetes rule for label and annotation keys: a name of at most 63
// characters, optionally preceded by a DNS subdomain and a slash.
func isQualifiedName(s string) bool {
	prefix, name, found := strings.Cut(s, "/")
	if !found {
		name, prefix = s, ""
	}
	if found && !dnsname.IsSubdomain(prefix) {
		return false
	}
	return name != "" && len(name) <= maxLabelPart && labelName.MatchString(name)
}
