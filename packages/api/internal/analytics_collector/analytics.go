package analyticscollector

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/jellydator/ttlcache/v3"
	"github.com/posthog/posthog-go"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/api/internal/utils"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
)

const (
	teamGroup           = "team"
	placeholderProperty = "first interaction"

	// Server events have no user behind them. Each is keyed by the team or the
	// sandbox it describes: PostHog reroutes a distinct ID with a high,
	// sustained event rate to its overflow ingestion, which can lag by hours,
	// so a single shared ID for every event put all of them there.
	teamDistinctIDPrefix    = "team_"
	sandboxDistinctIDPrefix = "sandbox_"

	// The distinct IDs above are not people, so events must not create person
	// profiles for them.
	processPersonProfileKey = "$process_person_profile"

	infraVersionKey = "infra_version"
	infraVersion    = "v1"

	// duplicates the team group key: PostHog is not promoting $groups.team to $group_0
	teamIDKey = "team_id"

	// clusterKey names the cluster an event came from, so PostHog can count
	// starts per cluster. The value is the api's DEPLOYMENT_ENVIRONMENT
	// setting.
	clusterKey = "cluster"

	// teamIdentifyTTL bounds how long IdentifyAnalyticsTeam suppresses an
	// unchanged identify for a team. PostHog persists group properties, so
	// re-sending an identical $groupidentify only adds ingestion volume; the
	// periodic refresh covers properties lost or edited on the PostHog side.
	teamIdentifyTTL = 24 * time.Hour

	// identifiedTeamsCapacity bounds the identify cache, which has no eviction
	// goroutine: expired entries read as misses and are refreshed in place, so
	// the bound only matters for teams the process never sees again.
	identifiedTeamsCapacity = 100_000

	jsSDKUserAgentPrefix     = "e2b-js-sdk/"
	pythonSDKUserAgentPrefix = "e2b-python-sdk/"
)

type PosthogClient struct {
	client posthog.Client

	// cluster is set on every captured event when not empty.
	cluster string

	// posthog-go closes its message channel in Close; closed keeps Enqueue
	// from sending once Close has started.
	mu     sync.RWMutex
	closed bool

	// identifiedTeams maps a team ID to the name last sent to PostHog.
	identifiedTeams *ttlcache.Cache[string, string]
	// identifying marks the teams with an identify in flight. Concurrent
	// callers for such a team return instead of waiting, and one identify at
	// a time per team keeps the cached name equal to the one enqueued last.
	identifying sync.Map

	// rollups holds the events CountAnalyticsTeamEvent counted and has not
	// sent yet.
	rollups *eventRollups
}

// Option configures a PosthogClient.
type Option func(*PosthogClient)

// WithCluster tags every captured event with the cluster the API runs in.
// An empty value adds no property.
func WithCluster(cluster string) Option {
	return func(p *PosthogClient) { p.cluster = cluster }
}

func NewPosthogClient(ctx context.Context, posthogAPIKey string, opts ...Option) (*PosthogClient, error) {
	posthogLogger := posthog.StdLogger(log.New(os.Stderr, "posthog ", log.LstdFlags), false)

	enabled := strings.TrimSpace(posthogAPIKey) != ""
	if !enabled {
		logger.L().Info(ctx, "No Posthog API key provided, silencing logs")

		writer := &utils.NoOpWriter{}
		posthogLogger = posthog.StdLogger(log.New(writer, "posthog ", log.LstdFlags), false)
	}

	identifiedTeams := newIdentifiedTeams(teamIdentifyTTL)

	client, err := posthog.NewWithConfig(posthogAPIKey, posthog.Config{
		Interval:  30 * time.Second,
		BatchSize: 100,
		Verbose:   false,
		Logger:    posthogLogger,
		Callback:  identifyFailures{identifiedTeams: identifiedTeams},
	})
	if err != nil {
		logger.L().Fatal(ctx, "error initializing Posthog client", zap.Error(err))
	}

	p := &PosthogClient{
		client:          client,
		identifiedTeams: identifiedTeams,
		rollups:         newEventRollups(),
	}
	for _, opt := range opts {
		opt(p)
	}

	// Without an API key nothing is sent, so nothing is counted either.
	if enabled {
		p.startRollups(ctx, rollupInterval)
	}

	return p, nil
}

// NewPosthogClientWithClient wraps an existing PostHog client — tests inject a
// recording client through it.
func NewPosthogClientWithClient(client posthog.Client, opts ...Option) *PosthogClient {
	p := newPosthogClient(client, teamIdentifyTTL)
	for _, opt := range opts {
		opt(p)
	}

	return p
}

// newPosthogClient wraps an enqueuing client. Tests inject a recording client
// and a short identify TTL through it.
func newPosthogClient(client posthog.Client, identifyTTL time.Duration) *PosthogClient {
	return &PosthogClient{
		client:          client,
		identifiedTeams: newIdentifiedTeams(identifyTTL),
		rollups:         newEventRollups(),
	}
}

// newIdentifiedTeams builds the identify cache. It is deliberately never
// started: reads treat expired entries as misses and writes refresh them in
// place, so the eviction goroutine would only reclaim memory, and its Stop is
// a no-op when Close runs before that goroutine has been scheduled.
func newIdentifiedTeams(ttl time.Duration) *ttlcache.Cache[string, string] {
	return ttlcache.New(
		ttlcache.WithTTL[string, string](ttl),
		ttlcache.WithDisableTouchOnHit[string, string](),
		ttlcache.WithCapacity[string, string](identifiedTeamsCapacity),
	)
}

// identifyFailures is the posthog-go upload callback. A $groupidentify that
// PostHog failed to ingest forgets its team, so the next request re-sends it
// instead of waiting out the TTL.
type identifyFailures struct {
	identifiedTeams *ttlcache.Cache[string, string]
}

func (identifyFailures) Success(posthog.APIMessage) {}

func (f identifyFailures) Failure(msg posthog.APIMessage, _ error) {
	identify, ok := msg.(posthog.GroupIdentifyInApi)
	if !ok || identify.Properties["$group_type"] != teamGroup {
		return
	}

	if teamID, ok := identify.Properties["$group_key"].(string); ok {
		f.identifiedTeams.Delete(teamID)
	}
}

func (p *PosthogClient) Close() error {
	// The counted events go out before the client stops taking messages.
	p.stopRollups()

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()

		return nil
	}
	p.closed = true
	p.mu.Unlock()

	return ignoreDisabled(p.client.Close())
}

// enqueue drops the message once Close has started.
func (p *PosthogClient) enqueue(msg posthog.Message) error {
	p.mu.RLock()
	defer p.mu.RUnlock()

	if p.closed {
		return nil
	}

	return ignoreDisabled(p.client.Enqueue(msg))
}

// posthog-go fails every call with ErrSDKDisabled when built without an API
// key. Analytics being off is not an error.
func ignoreDisabled(err error) error {
	if errors.Is(err, posthog.ErrSDKDisabled) {
		return nil
	}

	return err
}

// IdentifyAnalyticsTeam sets the team group's properties in PostHog. Handlers
// call it on every request, so the identify is sent only when the cached name
// for the team is missing or differs: for a new or renamed team, after a
// restart, once per TTL, and again after PostHog reports a failed upload.
// Nothing here waits: a caller that finds an identify for the team already in
// flight returns, and the next request re-checks the cache.
// Any property added here that can vary per team must join the cached value.
func (p *PosthogClient) IdentifyAnalyticsTeam(ctx context.Context, teamID string, teamName string) {
	if p.teamIdentified(teamID, teamName) {
		return
	}

	if _, inFlight := p.identifying.LoadOrStore(teamID, struct{}{}); inFlight {
		return
	}
	defer p.identifying.Delete(teamID)

	if p.teamIdentified(teamID, teamName) {
		return
	}

	// Record the identify before enqueueing: posthog-go can report an upload
	// failure from its own goroutine as soon as the message is handed off, and
	// that Delete has to land after this Set.
	p.identifiedTeams.Set(teamID, teamName, ttlcache.DefaultTTL)

	err := p.enqueue(posthog.GroupIdentify{
		Type: teamGroup,
		Key:  teamID,
		Properties: posthog.NewProperties().
			Set(placeholderProperty, true).
			Set("name", teamName),
	},
	)
	if err != nil {
		p.identifiedTeams.Delete(teamID)
		logger.L().Error(ctx, "error when setting group property in Posthog", zap.Error(err))
	}
}

func (p *PosthogClient) teamIdentified(teamID, teamName string) bool {
	sent := p.identifiedTeams.Get(teamID)

	return sent != nil && sent.Value() == teamName
}

// CreateAnalyticsTeamEvent sends an event about a team as a whole.
func (p *PosthogClient) CreateAnalyticsTeamEvent(ctx context.Context, teamID, event string, properties posthog.Properties) {
	p.createAnalyticsEvent(ctx, teamDistinctIDPrefix+teamID, teamID, event, properties)
}

// CreateAnalyticsSandboxEvent sends an event about one sandbox. It is keyed by
// the sandbox, since a team starting sandboxes at a high rate would otherwise
// concentrate all of its sandbox events on the team's distinct ID.
func (p *PosthogClient) CreateAnalyticsSandboxEvent(ctx context.Context, teamID, sandboxID, event string, properties posthog.Properties) {
	p.CreateAnalyticsSandboxEventAt(ctx, teamID, sandboxID, event, properties, time.Time{}, "")
}

// CreateAnalyticsSandboxEventAt sends an event about one sandbox that took
// place at timestamp rather than now. A zero timestamp means now; a non-empty
// eventUUID gives PostHog a stable key to deduplicate repeated reports of the
// same execution.
func (p *PosthogClient) CreateAnalyticsSandboxEventAt(ctx context.Context, teamID, sandboxID, event string, properties posthog.Properties, timestamp time.Time, eventUUID string) {
	if err := p.captureAt(sandboxDistinctIDPrefix+sandboxID, teamID, event, properties, timestamp, eventUUID); err != nil {
		logger.L().Error(ctx, "error when sending event to Posthog", zap.Error(err))
	}
}

func (p *PosthogClient) createAnalyticsEvent(ctx context.Context, distinctID, teamID, event string, properties posthog.Properties) {
	if err := p.capture(distinctID, teamID, event, properties); err != nil {
		logger.L().Error(ctx, "error when sending event to Posthog", zap.Error(err))
	}
}

// capture enqueues an event and returns the error, for a caller that does
// more than log it.
func (p *PosthogClient) capture(distinctID, teamID, event string, properties posthog.Properties) error {
	return p.captureAt(distinctID, teamID, event, properties, time.Time{}, "")
}

// captureAt is capture for an event that took place at timestamp; the client
// stamps a zero timestamp with the time it enqueues the event, and generates a
// random UUID when eventUUID is empty.
func (p *PosthogClient) captureAt(distinctID, teamID, event string, properties posthog.Properties, timestamp time.Time, eventUUID string) error {
	if p.cluster != "" {
		properties = properties.Set(clusterKey, p.cluster)
	}

	return p.enqueue(posthog.Capture{
		Uuid:       eventUUID,
		DistinctId: distinctID,
		Event:      event,
		Timestamp:  timestamp,
		Properties: properties.
			Set(infraVersionKey, infraVersion).
			Set(teamIDKey, teamID).
			Set(processPersonProfileKey, false),
		Groups: posthog.NewGroups().
			Set("team", teamID),
	})
}

func (p *PosthogClient) GetPackageToPosthogProperties(header *http.Header) posthog.Properties {
	properties := posthog.NewProperties().
		Set("browser", header.Get("browser")).
		Set("lang", header.Get("lang")).
		Set("lang_version", header.Get("lang_version")).
		Set("machine", header.Get("machine")).
		Set("os", header.Get("os")).
		Set("package_version", header.Get("package_version")).
		Set("processor", header.Get("processor")).
		Set("publisher", header.Get("publisher")).
		Set("release", header.Get("release")).
		Set("sdk_runtime", header.Get("sdk_runtime")).
		Set("system", header.Get("system"))

	if userAgent := header.Get("User-Agent"); userAgent != "" {
		properties = properties.Set("user_agent", userAgent)

		if name, version, ok := integrationFromUserAgent(userAgent); ok {
			properties = properties.
				Set("integration", name).
				Set("integration_version", version)
		}
	}

	return properties
}

// integrationFromUserAgent extracts the integration wrapping the E2B SDK from
// a User-Agent like "e2b-js-sdk/1.2.3 e2b-cli/1.0.5": the first "name/version"
// token following an SDK token. Requiring the SDK token first prevents
// misreading browser User-Agents (e.g. "Mozilla/5.0 ...") as integrations.
func integrationFromUserAgent(userAgent string) (name, version string, ok bool) {
	sawSDK := false

	for token := range strings.FieldsSeq(userAgent) {
		if strings.HasPrefix(token, jsSDKUserAgentPrefix) || strings.HasPrefix(token, pythonSDKUserAgentPrefix) {
			sawSDK = true

			continue
		}

		if !sawSDK {
			continue
		}

		if name, version, found := strings.Cut(token, "/"); found && name != "" && version != "" {
			return name, version, true
		}
	}

	return "", "", false
}
