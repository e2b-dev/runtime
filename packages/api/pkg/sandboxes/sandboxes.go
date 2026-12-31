// Package sandboxes is the api's sandbox lifecycle for a binary built on it,
// for a team the caller names, with the semantics of the REST API. The caller
// has verified that it may act for the team: the lifecycle checks no team
// permissions, except that, as the REST API does, it refuses a banned or
// blocked team for create, its template check, resume, connect, extend, pause,
// fork and every update, and serves it for kill, get, list, metrics and logs.
package sandboxes

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
)

// Service runs a team's sandbox lifecycle. Every error is a
// *httperror.APIError (package
// github.com/e2b-dev/infra/packages/shared/pkg/apierrors/httperror) carrying
// the REST status code and the client message. Its Err wraps
// ErrTemplateRefused, ErrMaxLifetimeExceeded, ErrAlreadyRunning,
// ErrTeamBlocked, sandboxtypes.ErrSandboxKilled (a sandbox being removed) or
// *sandboxtypes.LimitExceededError (the team's concurrent sandbox limit) for
// those refusals, and its ErrorCode names placement failures and idempotency
// conflicts as REST does. An error whose Err implements
// RetryAfter() time.Duration is retryable after that delay.
//
//nolint:interfacebloat // one method per REST sandbox route, served by one implementation
type Service interface {
	// Create answers a keyed retry's recorded error with its status, client
	// message, error code and retryability, and an Err that wraps the
	// refusals above, or the request timeout, that the recorded Err wrapped.
	Create(ctx context.Context, teamID uuid.UUID, req CreateSandboxRequest) (Sandbox, error)
	// Get answers what the REST API's GET /sandboxes/{sandboxID} answers a
	// member who may write; the caller withholds EnvdAccessToken and the
	// network rules' transforms from a member who may only read. sandboxID
	// may end in a client ID suffix, as the REST path takes it.
	Get(ctx context.Context, teamID uuid.UUID, sandboxID string) (Sandbox, error)
	// List answers the page the REST API's GET /v2/sandboxes answers.
	List(ctx context.Context, teamID uuid.UUID, req ListRequest) (ListPage, error)
	Kill(ctx context.Context, teamID uuid.UUID, sandboxID string) error
	// Pause pauses a running sandbox as POST /sandboxes/{sandboxID}/pause does
	// with the body req stands for.
	Pause(ctx context.Context, teamID uuid.UUID, sandboxID string, req PauseRequest) error
	// Fork forks a running sandbox as POST /sandboxes/{sandboxID}/fork does
	// with the body and Idempotency-Key req stands for. It answers one result
	// per requested fork, in order; its error refuses the whole request,
	// before any fork started.
	Fork(ctx context.Context, teamID uuid.UUID, sandboxID string, req ForkRequest) ([]ForkResult, error)
	// Resume resumes a paused sandbox; a zero timeout is the REST default.
	Resume(ctx context.Context, teamID uuid.UUID, sandboxID string, timeout time.Duration) (Sandbox, error)
	// SetTimeout, Refresh, UpdateNetwork and SetPausedRetention take a
	// sandboxID that may end in a client ID suffix, as their REST paths do.
	//
	// SetTimeout makes a running sandbox end timeout from now, capped at its
	// maximum lifetime, and returns the end time it set, as POST
	// /sandboxes/{sandboxID}/timeout does. A zero timeout ends it now.
	SetTimeout(ctx context.Context, teamID uuid.UUID, sandboxID string, timeout time.Duration) (time.Time, error)
	// Refresh extends a running sandbox to end duration from now, as POST
	// /sandboxes/{sandboxID}/refreshes does: nil or a duration under the REST
	// default takes the default, the end time never moves earlier, and it is
	// capped at the maximum lifetime. It returns the sandbox's end time.
	Refresh(ctx context.Context, teamID uuid.UUID, sandboxID string, duration *time.Duration) (time.Time, error)
	// UpdateNetwork replaces a running sandbox's egress configuration, as PUT
	// /sandboxes/{sandboxID}/network does.
	UpdateNetwork(ctx context.Context, teamID uuid.UUID, sandboxID string, update NetworkUpdate) error
	// SetPausedRetention replaces the sandbox's paused retention, as PUT
	// /sandboxes/{sandboxID}/paused-retention does; nil removes it.
	SetPausedRetention(ctx context.Context, teamID uuid.UUID, sandboxID string, retention *time.Duration) error
	// Connect extends a running sandbox's timeout, never shortening it, or
	// resumes a paused one, as POST /v2/sandboxes/{sandboxID}/connect does.
	// sandboxID may end in a client ID suffix, as the REST path takes it.
	// resumed is whether this call resumed the sandbox, which REST answers
	// with 201 instead of 200.
	Connect(ctx context.Context, teamID uuid.UUID, sandboxID string, req ConnectRequest) (sbx Sandbox, resumed bool, err error)
	// Logs reads a page of the sandbox's logs, as GET
	// /v2/sandboxes/{sandboxID}/logs does. sandboxID may end in a client ID
	// suffix. A sandbox that does not exist has no logs.
	Logs(ctx context.Context, teamID uuid.UUID, sandboxID string, req LogsRequest) ([]LogEntry, error)
	// CheckTemplate applies a create's template rules to templateRef, as the
	// create request's templateID, and starts nothing.
	CheckTemplate(ctx context.Context, teamID uuid.UUID, templateRef string) (Template, error)
	// ListMetrics answers the latest metric of each of sandboxIDs that has
	// one, keyed by sandbox ID without its client ID suffix, as GET
	// /sandboxes/metrics does. Each ID may end in a client ID suffix.
	ListMetrics(ctx context.Context, teamID uuid.UUID, sandboxIDs []string) (map[string]Metric, error)
	// GetMetrics answers the sandbox's metrics from start to end, in Unix
	// seconds, as GET /sandboxes/{sandboxID}/metrics does: a nil start or end
	// is the sandbox's first or last metric. sandboxID may end in a client ID
	// suffix.
	GetMetrics(ctx context.Context, teamID uuid.UUID, sandboxID string, start, end *int64) ([]Metric, error)
}

// ErrTemplateRefused marks a create refused for its template: not found, not
// accessible to the team, not available in the team's cluster, with an envd
// too old for secured access, or with a size the team cannot start.
var ErrTemplateRefused = errors.New("template refused")

// ErrMaxLifetimeExceeded marks a timeout refused because the sandbox is past
// its maximum lifetime.
var ErrMaxLifetimeExceeded = errors.New("sandbox max lifetime exceeded")

// ErrAlreadyRunning marks a resume refused because the sandbox is running.
var ErrAlreadyRunning = errors.New("sandbox already running")

// ErrTeamBlocked marks a create, template check, resume, connect, extend,
// pause or update refused because the team is banned or blocked.
var ErrTeamBlocked = errors.New("team blocked")

type CreateSandboxRequest struct {
	// Key is the team's idempotency key, as the REST Idempotency-Key header
	// takes it: a retry with the same key and request answers the recorded
	// result. Empty creates without idempotency.
	Key        string
	TemplateID string
	// Timeout is the sandbox's lifetime; zero is the REST default.
	Timeout  time.Duration
	Metadata map[string]string
	EnvVars  map[string]string
	// AllowInternetAccess and AllowPublicTraffic are nil for the REST default.
	AllowInternetAccess *bool
	AllowPublicTraffic  *bool
	CPUCount            *int32
	MemoryMB            *int32
	AutoPause           *bool
	AutoPauseMemory     *bool
	AutoResume          *bool
	PausedRetention     *time.Duration
	Network             *Network
	IAMTokens           map[string]IAMToken
	VolumeMounts        []VolumeMount
	// WorkloadType, WorkloadID and WorkloadRevision name the workload the
	// sandbox's telemetry carries. Only a trusted caller sets them; the REST
	// API has no field for them. Left out of the JSON form when empty, so the
	// idempotency fingerprint of a request without them is unchanged. Without
	// a valid type and ID, the sandbox names itself.
	WorkloadType     string `json:",omitempty"`
	WorkloadID       string `json:",omitempty"`
	WorkloadRevision string `json:",omitempty"`
}

// ConnectRequest is the body of POST /v2/sandboxes/{sandboxID}/connect.
// Memory, MemoryMB and CPUCount apply only when the connect resumes the
// sandbox.
type ConnectRequest struct {
	// Timeout is nil for the REST default. It counts in whole seconds, rounded
	// up; zero or less is refused as REST refuses a timeout under 1.
	Timeout  *time.Duration
	Memory   *bool
	MemoryMB *int32
	CPUCount *int32
}

// Network has no AllowPublicTraffic: it is CreateSandboxRequest.AllowPublicTraffic.
type Network struct {
	AllowOut        []string
	DenyOut         []string
	Rules           map[string][]NetworkRule
	EgressProxy     *EgressProxy
	HTTPSPorts      []uint32
	MaskRequestHost *string
	// DNSServers is nil to allow the default nameserver; empty allows none.
	DNSServers           *[]string
	ExposeLocalhostPorts *bool
}

type NetworkRule struct {
	TransformHeaders map[string]string
}

type EgressProxy struct {
	Address  string
	Username *string
	Password *string
	TLS      *EgressProxyTLS
}

type EgressProxyTLS struct {
	Enabled    bool
	ServerName *string
	CACert     *string
}

// PauseRequest is the REST API's pause body. Its zero value is the default
// pause: a memory snapshot that proceeds past a guest agent that does not
// answer.
type PauseRequest struct {
	// FilesystemOnly takes a filesystem-only snapshot, as memory: false does.
	FilesystemOnly bool
	// RequireHealthyGuest refuses the pause while the guest agent does not
	// answer, as requireHealthyGuest: true does.
	RequireHealthyGuest bool
}

// ForkRequest is the REST API's fork body and its Idempotency-Key.
type ForkRequest struct {
	// Key is the team's idempotency key, as for CreateSandboxRequest. Empty
	// forks without idempotency.
	Key string
	// Count is how many sandboxes to fork; nil is one, as a body without
	// count.
	Count *int32
	// TimeoutSeconds is each fork's lifetime; nil is the REST default.
	TimeoutSeconds *int32
}

// ForkResult is one requested fork: Sandbox when it started, Error when it
// did not. Exactly one is set.
type ForkResult struct {
	Sandbox *Sandbox
	Error   *ForkError
}

// ForkError is the REST status and client message that kept one fork from
// starting, as the REST API answers them in the fork's entry.
type ForkError struct {
	Code    int
	Message string
}

// NetworkUpdate is the REST API's network update body. A nil field is one the
// body leaves out, which clears it; an empty one is sent empty.
type NetworkUpdate struct {
	AllowOut *[]string
	DenyOut  *[]string
	// DNSServers is nil to allow the default nameserver; empty allows none.
	DNSServers          *[]string
	EgressProxy         *EgressProxy
	Rules               *map[string][]NetworkRuleDetail
	AllowInternetAccess *bool
}

type IAMToken struct {
	Audience  string
	TokenType string
}

type VolumeMount struct {
	Name string
	Path string
	// Deny lists paths relative to the volume root the mount does not
	// expose. Left out of the JSON form when empty, so the idempotency
	// fingerprint of a request without it is unchanged.
	Deny []string `json:",omitempty"`
}

// Sandbox is a created, read or resumed sandbox, as GET /sandboxes/{sandboxID}
// answers it. A field the REST API leaves out is empty.
type Sandbox struct {
	SandboxID          string
	TemplateID         string
	EnvdVersion        string
	EnvdAccessToken    string
	TrafficAccessToken string
	Domain             string
	State              State
	// EndTime is set while the sandbox runs: when it times out.
	EndTime  time.Time
	Metadata map[string]string
	Alias    string
	// HasAlias is whether the REST API answers Alias, which may be empty.
	HasAlias  bool
	CPUCount  int32
	MemoryMB  int32
	ClientID  string
	StartTime time.Time
	// Pause is set while the sandbox is paused or pausing.
	Pause                  *PauseInfo
	MaxCPUCount            *int32
	MaxMemoryMB            *int32
	DiskSizeMB             int32
	AllowInternetAccess    *bool
	Network                *NetworkDetail
	Lifecycle              *Lifecycle
	PausedRetentionSeconds *int64
	VolumeMounts           *[]VolumeMount
}

// Detail is the rest of the REST API's sandbox detail. A nil field is one the
// REST API leaves out or answers as null. A nil Sandbox.Metadata is one too.

// PauseInfo is the REST API's detail of a paused sandbox.
type PauseInfo struct {
	// EndTime is the time the REST API answers as endAt.
	EndTime time.Time
	// Mode is empty until the pause has finished.
	Mode PauseMode
	// ExpireTime is nil when the paused sandbox is never deleted.
	ExpireTime *time.Time
	// EnvdUnresponsive is whether the guest agent did not answer when the
	// snapshot was taken.
	EnvdUnresponsive bool
}

// NetworkDetail is the REST API's network object of a sandbox detail. Its
// EgressProxy never carries Password or TLS.CACert.
type NetworkDetail struct {
	AllowPublicTraffic   *bool
	AllowOut             *[]string
	DenyOut              *[]string
	DNSServers           *[]string
	EgressProxy          *EgressProxy
	ExposeLocalhostPorts *bool
	HTTPSPorts           *[]uint32
	MaskRequestHost      *string
	Rules                *map[string][]NetworkRuleDetail
}

type NetworkRuleDetail struct {
	Transform *NetworkTransform
}

type NetworkTransform struct {
	Headers *map[string]string
}

type Lifecycle struct {
	AutoResume bool
	OnTimeout  OnTimeout
}

type OnTimeout string

const (
	OnTimeoutKill  OnTimeout = "kill"
	OnTimeoutPause OnTimeout = "pause"
)

type PauseMode string

const (
	PauseModeFull       PauseMode = "full"
	PauseModeFilesystem PauseMode = "filesystem"
)

type State string

const (
	StateRunning State = "running"
	StatePaused  State = "paused"
)

// ListRequest is the query of GET /v2/sandboxes.
type ListRequest struct {
	// States are the states to list. Empty lists running and paused sandboxes.
	States []State
	// Metadata keeps the sandboxes whose metadata has every key with its
	// value. Empty sets no filter.
	Metadata map[string]string
	// Ascending lists the oldest sandboxes first instead of the newest.
	Ascending bool
	// StartedAfter keeps the sandboxes started at or after it. Zero keeps all.
	StartedAfter time.Time
	// Template keeps the sandboxes of a template ID or alias. Nil keeps all.
	Template *string
	// Limit is the page size, capped at 100. Zero is 100.
	Limit int32
	// PageToken is the previous page's NextPageToken. Empty is the first page.
	PageToken string
}

// ListPage is a page of listed sandboxes. A listed sandbox carries only what
// GET /v2/sandboxes answers: no tokens, domain, network, lifecycle or size
// limits, and its Pause has no Mode.
type ListPage struct {
	Sandboxes []Sandbox
	// NextPageToken continues the list. Empty on the last page.
	NextPageToken string
	// PageTokens[i] continues the list after Sandboxes[i], for a caller that
	// answers only the first i+1 sandboxes.
	PageTokens []string
	// TotalRunning counts the running sandboxes the filters match, across all
	// pages. Nil when running sandboxes are not listed.
	TotalRunning *int
}

// Template is the template a create would start.
type Template struct {
	ID          string
	EnvdVersion string
}

// Metric is the REST API's SandboxMetric. TimestampUnix is the REST field as
// the cluster reports it.
type Metric struct {
	Timestamp     time.Time
	TimestampUnix int64
	CPUCount      int32
	CPUUsedPct    float32
	MemUsed       int64
	MemTotal      int64
	MemCache      int64
	DiskUsed      int64
	DiskTotal     int64
}

// LogsRequest is the query of GET /v2/sandboxes/{sandboxID}/logs. A nil field
// is one the query leaves out.
type LogsRequest struct {
	// Cursor is the REST cursor, in milliseconds since the Unix epoch.
	Cursor *int64
	Limit  *int32
	// Direction is backward when empty.
	Direction LogsDirection
	// Level is the lowest level to return. Empty returns every level.
	Level  LogLevel
	Search *string
}

type LogsDirection string

const (
	LogsDirectionForward  LogsDirection = "forward"
	LogsDirectionBackward LogsDirection = "backward"
)

// LogLevel is a level as the REST API answers it.
type LogLevel string

const (
	LogLevelDebug LogLevel = "debug"
	LogLevelInfo  LogLevel = "info"
	LogLevelWarn  LogLevel = "warn"
	LogLevelError LogLevel = "error"
)

// LogEntry is a log entry as GET /v2/sandboxes/{sandboxID}/logs answers it. A
// nil Fields is one the REST API answers as null.
type LogEntry struct {
	Timestamp time.Time
	Level     LogLevel
	Message   string
	Fields    map[string]string
}
