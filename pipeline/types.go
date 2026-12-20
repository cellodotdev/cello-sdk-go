// Package pipeline declares cello Pipelines in Go and renders them as the
// cello.dev/v1alpha1 manifests the orchestrator reconciles.
//
// The types mirror the Pipeline custom resource field for field (see
// docs/adr/0005-pipeline-manifests.md). The zero value of an optional field
// leaves it out of the manifest.
package pipeline

import "time"

// Pipeline is one durable multi-stage pipeline definition.
type Pipeline struct {
	// Name is metadata.name: a DNS-1123 subdomain.
	Name string
	// Namespace is metadata.namespace. Empty leaves the namespace to the applier.
	Namespace string
	// Labels and Annotations are copied to metadata. Keys are written sorted.
	Labels, Annotations map[string]string
	// Schedule is a five-field cron expression evaluated in UTC. Empty means the
	// scheduler never starts a run of this pipeline.
	Schedule string
	// Suspend stops schedule ticks and the trigger endpoint from starting runs.
	// Runs already in progress continue.
	Suspend bool
	// HistoryLimit keeps only the newest finished runs of an outcome. Nil keeps
	// runs for the orchestrator-wide retention age.
	HistoryLimit *HistoryLimit
	// ConcurrencyPolicy says what happens when a scheduled run is due while an
	// earlier run is still running. Empty means the CRD default, Forbid.
	ConcurrencyPolicy ConcurrencyPolicy
	// RunTimeout limits a run, measured from its start. Zero means no limit.
	RunTimeout time.Duration
	// Stages run in order; each completes durably before the next starts.
	Stages []Stage
}

// Stage is one step of a Pipeline, run by the workers registered for its name.
type Stage struct {
	// Name identifies the stage within the pipeline. It is also the task name the
	// stage's workers register under (worker protocol v1).
	Name string
	// Image is the container image that runs the stage.
	Image string
	// Command overrides the image entrypoint.
	Command []string
	// FanOut splits the previous stage's output arrays into tasks. Empty means no
	// fan-out. The first stage cannot fan out.
	FanOut FanOut
	// BatchSize is the number of items in each task of a PerItem stage. Zero
	// leaves the CRD default of 1 in place.
	BatchSize int
	// MaxParallel limits how many tasks of the stage are assigned at once, across
	// runs. Zero means no limit.
	MaxParallel int
	// Retry delivers a failed task again. Nil means the first failure is final.
	Retry *Retry
	// FailurePolicy says what a failed task means for the run. Empty means the
	// CRD default, FailFast.
	FailurePolicy FailurePolicy
	// MaxFailedPercent is the share of the stage's tasks, 0 to 100, that may fail
	// with FailurePolicy Continue before the run fails. Nil leaves the CRD default
	// of 100.
	MaxFailedPercent *int
	// RateLimit limits how fast the stage's tasks are claimed and lets workers
	// pause the stage. Nil means no limit.
	RateLimit *RateLimit
	// Timeout limits one delivery of a task, measured from the claim. Zero means no
	// limit.
	Timeout time.Duration
	// Worker sets how many workers serve the stage and how many tasks each runs
	// at once. Nil leaves the worker block out of the manifest.
	Worker *Worker
}

// WorkerMode is the CRD's stage.worker.mode.
type WorkerMode string

// Worker modes.
const (
	// Deployment keeps a range of long-running worker replicas for the stage. It is the CRD default.
	Deployment WorkerMode = "Deployment"
	// Job runs one worker pod per task, as a Kubernetes Job. The worker uses the single-task
	// lifecycle (worker.SingleTask); the stage needs MaxParallel.
	Job WorkerMode = "Job"
)

// Worker sets how a stage's workers run: their count, concurrency, environment and the pod
// they run in. The core/v1 types it uses are mirrors of the pinned CRD schema, with quantities
// as strings; see docs/adr/0005-pipeline-manifests.md.
type Worker struct {
	// Mode is Deployment or Job. Empty leaves the field out, which the CRD reads as Deployment.
	Mode WorkerMode
	// Replicas is the range of worker replicas that serve the stage. It is required for
	// mode Deployment and not allowed for mode Job. Nil leaves the field out.
	Replicas *Replicas
	// Capacity is the number of tasks one worker runs at once. Zero leaves the
	// field out, so the worker's own default applies. Otherwise it must be 1 to 1024, and 1
	// with mode Job.
	Capacity int
	// Env sets environment variables of the worker container, in order; a Value may
	// reference earlier variables as $(NAME). Names starting with CELLO_ are rejected:
	// the orchestrator sets those itself and its values win. Empty leaves the field out.
	Env []EnvVar
	// EnvFrom imports every key of a Secret or ConfigMap as a variable. Keys starting
	// with CELLO_ are overridden by the orchestrator. Empty leaves the field out.
	EnvFrom []EnvFromSource
	// Resources are the compute resource requests and limits of the worker container. Nil
	// leaves the field out.
	Resources *ResourceRequirements
	// ServiceAccountName is the ServiceAccount the worker pods run as, a DNS-1123 subdomain.
	// Empty leaves the field out.
	ServiceAccountName string
	// ImagePullSecrets names the Secrets the kubelet uses to pull the stage image.
	// They must be in the pipeline's namespace, where the worker pods run. Each name
	// is a DNS-1123 subdomain. Empty leaves the field out.
	ImagePullSecrets []string
	// NodeSelector restricts the worker pods to nodes with these labels. Empty leaves the field out.
	NodeSelector map[string]string
	// Tolerations let the worker pods schedule onto tainted nodes. Empty leaves the field out.
	Tolerations []Toleration
	// TerminationGracePeriodSeconds is how long Kubernetes waits for a worker pod to stop
	// before it kills it. It is 0 or more. Nil leaves the field out, and the orchestrator sets
	// a default that leaves room for the drain.
	TerminationGracePeriodSeconds *int64
	// PodLabels and PodAnnotations are added to the worker pods' metadata. Keys are written sorted.
	PodLabels, PodAnnotations map[string]string
	// PodSecurityContext sets the security attributes of the whole worker pod. Nil leaves the
	// field out.
	PodSecurityContext *PodSecurityContext
	// SecurityContext sets the security attributes of the worker container. Nil leaves the
	// field out.
	SecurityContext *SecurityContext
}

// Replicas is the replica range of a stage's workers.
type Replicas struct {
	// Min is the lowest replica count the stage keeps. Zero is allowed.
	Min int
	// Max is the highest replica count. It is at least 1 and at least Min.
	Max int
}

// ResourceRequirements mirrors core/v1 ResourceRequirements. Quantities are strings in the
// Kubernetes syntax, such as "500m" or "1Gi", and are written unchanged.
type ResourceRequirements struct {
	// Claims names entries of the pod's resourceClaims that the container uses.
	Claims []ResourceClaim
	// Limits is the most of each resource the container may use, by resource name.
	Limits map[string]string
	// Requests is the least of each resource the container needs, by resource name.
	Requests map[string]string
}

// ResourceClaim mirrors core/v1 ResourceClaim.
type ResourceClaim struct {
	// Name is an entry of the pod's resourceClaims.
	Name string
	// Request selects one request of that claim. Empty uses all of them.
	Request string
}

// Toleration mirrors core/v1 Toleration.
type Toleration struct {
	Effect   string // NoSchedule, PreferNoSchedule or NoExecute; empty matches all effects
	Key      string // empty with operator Exists matches all keys
	Operator string // Exists or Equal; empty is Equal
	// TolerationSeconds is how long a NoExecute taint is tolerated. Nil tolerates it forever.
	TolerationSeconds *int64
	Value             string
}

// PodSecurityContext mirrors core/v1 PodSecurityContext. Pointer fields leave a value unset;
// false and 0 are values.
type PodSecurityContext struct {
	AppArmorProfile          *AppArmorProfile
	FSGroup                  *int64
	FSGroupChangePolicy      string
	RunAsGroup               *int64
	RunAsNonRoot             *bool
	RunAsUser                *int64
	SELinuxChangePolicy      string
	SELinuxOptions           *SELinuxOptions
	SeccompProfile           *SeccompProfile
	SupplementalGroups       []int64
	SupplementalGroupsPolicy string
	Sysctls                  []Sysctl
	WindowsOptions           *WindowsSecurityContextOptions
}

// SecurityContext mirrors core/v1 SecurityContext. Pointer fields leave a value unset; false and
// 0 are values.
type SecurityContext struct {
	AllowPrivilegeEscalation *bool
	AppArmorProfile          *AppArmorProfile
	Capabilities             *Capabilities
	Privileged               *bool
	ProcMount                string
	ReadOnlyRootFilesystem   *bool
	RunAsGroup               *int64
	RunAsNonRoot             *bool
	RunAsUser                *int64
	SELinuxOptions           *SELinuxOptions
	SeccompProfile           *SeccompProfile
	WindowsOptions           *WindowsSecurityContextOptions
}

// AppArmorProfile mirrors core/v1 AppArmorProfile.
type AppArmorProfile struct {
	LocalhostProfile string // required with Type Localhost
	Type             string // RuntimeDefault, Unconfined or Localhost
}

// SeccompProfile mirrors core/v1 SeccompProfile.
type SeccompProfile struct {
	LocalhostProfile string // required with Type Localhost
	Type             string // RuntimeDefault, Unconfined or Localhost
}

// SELinuxOptions mirrors core/v1 SELinuxOptions.
type SELinuxOptions struct {
	Level, Role, Type, User string
}

// WindowsSecurityContextOptions mirrors core/v1 WindowsSecurityContextOptions.
type WindowsSecurityContextOptions struct {
	GMSACredentialSpec     string
	GMSACredentialSpecName string
	HostProcess            *bool
	RunAsUserName          string
}

// Capabilities mirrors core/v1 Capabilities: Linux capabilities to add and drop.
type Capabilities struct {
	Add, Drop []string
}

// Sysctl mirrors core/v1 Sysctl, a kernel parameter of the pod.
type Sysctl struct {
	Name, Value string
}

// EnvVar is one environment variable of a stage's worker container. Value and
// ValueFrom are exclusive; with neither set the variable is the empty string.
type EnvVar struct {
	// Name is printable ASCII without '=' and does not start with CELLO_.
	Name string
	// Value is the literal value. Empty leaves the field out.
	Value string
	// ValueFrom reads the value from a Secret, a ConfigMap, the pod or the container's
	// resources. Nil leaves the field out.
	ValueFrom *EnvVarSource
}

// EnvVarSource says where a variable's value comes from. Exactly one field is set.
type EnvVarSource struct {
	// SecretKeyRef reads one key of a Secret in the pipeline's namespace.
	SecretKeyRef *KeyRef
	// ConfigMapKeyRef reads one key of a ConfigMap in the pipeline's namespace.
	ConfigMapKeyRef *KeyRef
	// FieldRef reads a field of the worker pod.
	FieldRef *FieldRef
	// ResourceFieldRef reads a resource request or limit of the worker container.
	ResourceFieldRef *ResourceFieldRef
	// FileKeyRef reads one key of an environment file that an init container wrote (the
	// Kubernetes EnvFiles feature gate).
	FileKeyRef *FileKeyRef
}

// FileKeyRef selects a key of an environment file in a volume. Every field is required.
type FileKeyRef struct {
	// Key is the key within the file.
	Key string
	// Optional leaves the variable unset when the file or key is missing. False leaves the
	// field out.
	Optional bool
	// Path is the file within the volume.
	Path string
	// VolumeName is the pod volume that holds the file.
	VolumeName string
}

// KeyRef selects one key of a Secret or ConfigMap.
type KeyRef struct {
	// Name is the Secret or ConfigMap: a DNS-1123 subdomain.
	Name string
	// Key is at most 253 letters, digits, '-', '_' or '.', is not "." and does not
	// start with "..".
	Key string
	// Optional leaves the variable unset when the object or key is missing. False
	// leaves the field out, and a missing key keeps the pod from starting.
	Optional bool
}

// FieldRef selects a field of the worker pod (the Kubernetes downward API).
type FieldRef struct {
	// APIVersion is the version FieldPath is written in. Empty leaves the field out, and
	// Kubernetes uses v1.
	APIVersion string
	// FieldPath is metadata.name, metadata.namespace, metadata.uid, spec.nodeName,
	// spec.serviceAccountName, status.hostIP, status.hostIPs, status.podIP,
	// status.podIPs, metadata.labels['<key>'] or metadata.annotations['<key>'].
	FieldPath string
}

// ResourceFieldRef selects a resource request or limit of a container of the worker pod.
type ResourceFieldRef struct {
	// ContainerName is the container whose resource is read. Empty leaves the field out, which
	// selects the worker container itself.
	ContainerName string
	// Resource is limits.cpu, limits.memory, limits.ephemeral-storage, requests.cpu,
	// requests.memory, requests.ephemeral-storage, or limits.hugepages-<size> or
	// requests.hugepages-<size>.
	Resource string
	// Divisor scales the value. Empty leaves the field out (Kubernetes uses 1). For cpu
	// it is 1m or 1; otherwise 1, 1k, 1M, 1G, 1T, 1P, 1E, 1Ki, 1Mi, 1Gi, 1Ti, 1Pi or 1Ei,
	// spelled exactly so.
	Divisor string
}

// EnvFromSource imports every key of one Secret or ConfigMap as a variable. Exactly
// one of SecretRef and ConfigMapRef is set.
type EnvFromSource struct {
	// Prefix is prepended to every imported name: printable ASCII without '=' that
	// does not start with CELLO_. Empty leaves the field out.
	Prefix string
	// SecretRef imports a Secret in the pipeline's namespace.
	SecretRef *SourceRef
	// ConfigMapRef imports a ConfigMap in the pipeline's namespace.
	ConfigMapRef *SourceRef
}

// SourceRef names a Secret or ConfigMap to import.
type SourceRef struct {
	// Name is a DNS-1123 subdomain.
	Name string
	// Optional lets the pod start when the object is missing. False leaves the field out.
	Optional bool
}

// Retry says how often a failed task of a stage is delivered again.
type Retry struct {
	// MaxAttempts is the number of counted deliveries a task may use, 1 to 100.
	MaxAttempts int
	// Backoff delays the retries. Nil means a task is retried at once.
	Backoff *Backoff
}

// Backoff is the delay between attempts of a failed task.
type Backoff struct {
	// Type is Fixed or Exponential.
	Type BackoffType
	// Initial is the delay before the second attempt. It is required.
	Initial time.Duration
	// Max caps an Exponential delay. Only Exponential may set it, and it must be at
	// least Initial. Zero leaves the CRD default cap in place.
	Max time.Duration
}

// RateLimit limits the claims of a stage's tasks and lets workers pause the stage.
// Max and Period are set together; a RateLimit sets them, Pause, or both.
type RateLimit struct {
	// Max is the number of claims allowed in any interval of length Period.
	Max int
	// Period is the length of the interval Max applies to.
	Period time.Duration
	// Pause is how long the stage queue pauses when a worker reports throttling.
	Pause *RateLimitPause
}

// RateLimitPause is how long a stage queue pauses when a worker reports throttling.
// The first pause lasts Initial; every further pause doubles, up to Max.
type RateLimitPause struct {
	// Initial is the length of the first pause. It is required.
	Initial time.Duration
	// Max caps the doubling. It is required and at least Initial.
	Max time.Duration
}

// HistoryLimit says how many finished runs of a pipeline are kept. At least one
// of Succeeded and Failed must be set.
type HistoryLimit struct {
	// Succeeded is how many of the newest succeeded runs are kept.
	Succeeded *int
	// Failed is how many of the newest failed and cancelled runs are kept.
	Failed *int
}

// ConcurrencyPolicy is the CRD's spec.concurrencyPolicy.
type ConcurrencyPolicy string

// Concurrency policies a Pipeline can name.
const (
	// Forbid skips a scheduled run while an earlier run is still running.
	Forbid ConcurrencyPolicy = "Forbid"
	// Allow starts a scheduled run even while an earlier one is still running.
	Allow ConcurrencyPolicy = "Allow"
)

// FanOut is the CRD's stage.fanOut.
type FanOut string

// Fan-out modes a stage can name.
const (
	// PerItem makes one task per BatchSize items of the previous stage's output.
	PerItem FanOut = "PerItem"
	// PerAvailableWorker makes one task per available worker.
	//
	// Deprecated: cello ADR-0005 marks this mode deprecated; use PerItem.
	PerAvailableWorker FanOut = "PerAvailableWorker"
)

// BackoffType is the CRD's backoff type.
type BackoffType string

// Backoff types.
const (
	// Fixed waits Initial before every retry.
	Fixed BackoffType = "Fixed"
	// Exponential doubles the wait from Initial, up to Max.
	Exponential BackoffType = "Exponential"
)

// FailurePolicy is the CRD's stage.failurePolicy.
type FailurePolicy string

// Failure policies.
const (
	// FailFast fails the run at the first failed task.
	FailFast FailurePolicy = "FailFast"
	// Continue lets failed tasks pass until MaxFailedPercent is exceeded. It needs
	// a stage with FanOut.
	Continue FailurePolicy = "Continue"
)
