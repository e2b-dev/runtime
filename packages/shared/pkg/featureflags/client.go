package featureflags

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/launchdarkly/go-sdk-common/v3/ldcontext"
	"github.com/launchdarkly/go-sdk-common/v3/ldlog"
	"github.com/launchdarkly/go-sdk-common/v3/ldreason"
	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	ldclient "github.com/launchdarkly/go-server-sdk/v7"
	"github.com/launchdarkly/go-server-sdk/v7/interfaces"
	"github.com/launchdarkly/go-server-sdk/v7/ldcomponents"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
)

// launchDarklyOfflineStore is a test fixture that provides dynamically updatable feature flag state
var launchDarklyOfflineStore = ldtestdata.DataSource()

var launchDarklyApiKey = os.Getenv("LAUNCH_DARKLY_API_KEY")

const waitForInit = 5 * time.Second

// Option configures NewClient and NewClientWithLogLevel.
type Option func(*options)

type options struct{ startOnInitTimeout bool }

// WithStartOnInitTimeout keeps the client when LaunchDarkly has not answered
// within waitForInit: it is Live and serves fallbacks until the stream
// connects, then follows the flags. A permanent failure, such as a rejected
// SDK key, still fails. Opt in only where running on fallbacks is safer than
// not starting.
func WithStartOnInitTimeout() Option {
	return func(o *options) { o.startOnInitTimeout = true }
}

// undefinedDeploymentEnvironment is the place key of a process whose
// configuration names no deployment environment. It keeps the context
// present, so the gap is visible in LaunchDarkly instead of silent.
const undefinedDeploymentEnvironment = "undefined"

// Config identifies the place a process runs in. Services embed it in their
// configuration struct, so the environment parser fills it with the rest.
type Config struct {
	// DeploymentEnvironment is the OpenTelemetry deployment.environment value
	// of this process, for example "staging".
	DeploymentEnvironment string `env:"DEPLOYMENT_ENVIRONMENT"`
}

type Client struct {
	ld                    *ldclient.LDClient
	static                bool
	deploymentEnvironment string
	serviceName           string
	contextProviders      []ContextProvider
}

func newClient(ld *ldclient.LDClient, static bool, deploymentEnvironment, serviceName string) *Client {
	if deploymentEnvironment == "" {
		deploymentEnvironment = undefinedDeploymentEnvironment
	}

	return &Client{ld: ld, static: static, deploymentEnvironment: deploymentEnvironment, serviceName: serviceName}
}

// applicationInfo names the process to LaunchDarkly. Every deployment
// environment reports into one LaunchDarkly environment, and the Monitoring
// tab splits evaluations by application only, so the application ID carries
// the environment next to the service name. An empty service name sends no
// metadata: the SDK drops it without an ID anyway.
func applicationInfo(deploymentEnvironment, serviceName, serviceVersion string) interfaces.ApplicationInfo {
	if serviceName == "" {
		return interfaces.ApplicationInfo{}
	}
	if deploymentEnvironment == "" {
		deploymentEnvironment = undefinedDeploymentEnvironment
	}

	return interfaces.ApplicationInfo{
		ApplicationID:      serviceName + "-" + deploymentEnvironment,
		ApplicationVersion: serviceVersion,
	}
}

// ContextProvider supplies an additional LD context on every flag evaluation.
// Services register providers to inject specific contexts without leaking that
// specificity into the shared client.
type ContextProvider func(ctx context.Context) ldcontext.Context

func NewClientWithDatasource(source *ldtestdata.TestDataSource) (*Client, error) {
	ldClient, err := ldclient.MakeCustomClient(
		"",
		ldclient.Config{
			DataSource: source,
			// Disable all outbound network traffic: no analytics events and no
			// diagnostic events. The SDK key is empty here so any network call
			// would fail and produce noise anyway.
			Events:           ldcomponents.NoEvents(),
			DiagnosticOptOut: true,
		},
		0)
	if err != nil {
		return nil, err
	}

	return &Client{ld: ldClient}, nil
}

// NewClient creates a client that adds a DeploymentEnvironmentKind context and,
// when serviceName is not empty, a ServiceKind context to every evaluation.
// The same names, with serviceVersion, identify the process as a LaunchDarkly
// application; see applicationInfo.
func NewClient(deploymentEnvironment, serviceName, serviceVersion string, opts ...Option) (*Client, error) {
	return NewClientWithLogLevel(deploymentEnvironment, serviceName, serviceVersion, ldlog.Info, opts...)
}

// connect makes the SDK client and waits up to wait for its first payload.
// On ErrInitializationTimeout the SDK keeps connecting in the background, and
// the client is kept if the caller opted in. Otherwise an error closes the
// client, stopping its event processor and data source. Close does not stop a
// stream still retrying its first connection: it keeps running until it
// connects.
//
//nolint:contextcheck // the constructors take no context; the warning is a one-off at startup
func connect(sdkKey string, cfg ldclient.Config, wait time.Duration, deploymentEnvironment, serviceName string, opts ...Option) (*Client, error) {
	var o options
	for _, opt := range opts {
		opt(&o)
	}

	ldClient, err := ldclient.MakeCustomClient(sdkKey, cfg, wait)
	if err != nil {
		if ldClient != nil && errors.Is(err, ldclient.ErrInitializationTimeout) {
			lastError := ldClient.GetDataSourceStatusProvider().GetStatus().LastError
			if lastError.Kind == interfaces.DataSourceErrorKindErrorResponse &&
				(lastError.StatusCode == http.StatusUnauthorized || lastError.StatusCode == http.StatusForbidden) {
				err = ldclient.ErrInitializationFailed
			}
		}
		if !o.startOnInitTimeout || !errors.Is(err, ldclient.ErrInitializationTimeout) {
			if ldClient != nil {
				_ = ldClient.Close()
			}

			return nil, err
		}

		logger.L().Warn(context.Background(), "LaunchDarkly client did not initialize in time; starting on flag fallbacks",
			zap.String("service", serviceName), zap.Duration("waited", wait), zap.Error(err))
	}

	return newClient(ldClient, false, deploymentEnvironment, serviceName), nil
}

// NewClientWithLogLevel creates a client with a specific log level.
// Use ldlog.Error to suppress INFO/WARN logs in CLI tools.
func NewClientWithLogLevel(deploymentEnvironment, serviceName, serviceVersion string, logLevel ldlog.LogLevel, opts ...Option) (*Client, error) {
	if firecrackerVersionsEnvErr != nil {
		return nil, firecrackerVersionsEnvErr
	}

	cfg := ldclient.Config{
		ApplicationInfo:  applicationInfo(deploymentEnvironment, serviceName, serviceVersion),
		Logging:          ldcomponents.Logging().MinLevel(logLevel),
		ServiceEndpoints: serviceEndpoints(),
	}

	sdkKey, err := configureAuthentication(&cfg)
	if err != nil {
		return nil, err
	}

	if sdkKey == "" {
		cfg.DataSource = launchDarklyOfflineStore
		cfg.Events = ldcomponents.NoEvents()
		cfg.DiagnosticOptOut = true
		ldClient, err := ldclient.MakeCustomClient("", cfg, 0)
		if err != nil {
			return nil, err
		}

		return newClient(ldClient, true, deploymentEnvironment, serviceName), nil
	}

	if path := os.Getenv(projectedTokenEnv); path != "" {
		if _, err := os.Stat(filepath.Join(filepath.Dir(path), "registered")); errors.Is(err, os.ErrNotExist) {
			opts = append(opts, WithStartOnInitTimeout())
		}
	}

	return connect(sdkKey, cfg, waitForInit, deploymentEnvironment, serviceName, opts...)
}

func configureAuthentication(cfg *ldclient.Config) (string, error) {
	if path := os.Getenv(projectedTokenEnv); path != "" {
		return configureProjected(cfg, path)
	}
	if launchDarklyApiKey != "" {
		return launchDarklyApiKey, nil
	}

	return configureOAuth(cfg)
}

// LAUNCH_DARKLY_BASE_URL redirects streaming, polling and events together.
func serviceEndpoints() interfaces.ServiceEndpoints {
	if baseURL := os.Getenv("LAUNCH_DARKLY_BASE_URL"); baseURL != "" {
		return ldcomponents.RelayProxyEndpoints(baseURL)
	}

	return interfaces.ServiceEndpoints{}
}

// Live reports whether flag values can change at runtime.
func (c *Client) Live() bool {
	return c != nil && c.ld != nil && !c.static
}

// Current reports whether the client receives flag changes now. A client that
// lost its connection still answers every read with its last value and no
// error, so a caller that must see a flag turned off asks this too. A client
// that is not Live never receives a change. A connection that broke without
// notice reads as Current until the client's read timeout shows the break.
func (c *Client) Current() bool {
	return c.Live() && c.ld.GetDataSourceStatusProvider().GetStatus().State == interfaces.DataSourceStateValid
}

// RegisterContextProvider registers a provider whose contexts are appended to
// every flag evaluation.
func (c *Client) RegisterContextProvider(provider ContextProvider) {
	c.contextProviders = append(c.contextProviders, provider)
}

func (c *Client) BoolFlag(ctx context.Context, flag BoolFlag, contexts ...ldcontext.Context) bool {
	return getFlag(ctx, c.ld, c.ld.BoolVariationCtx, flag, c.allContexts(ctx, contexts))
}

// BoolFlagWithError uses the fallback for a missing flag but reports unavailable
// flag data and other evaluation failures.
func (c *Client) BoolFlagWithError(ctx context.Context, flag BoolFlag, contexts ...ldcontext.Context) (bool, error) {
	if c == nil || c.ld == nil || !c.ld.Initialized() {
		return flag.Fallback(), ldclient.ErrClientNotInitialized
	}

	value, detail, err := c.ld.BoolVariationDetailCtx(ctx, flag.Key(), mergeContexts(ctx, c.allContexts(ctx, contexts)), flag.Fallback())
	if detail.Reason.GetErrorKind() == ldreason.EvalErrorFlagNotFound {
		return flag.Fallback(), nil
	}
	if err != nil {
		return flag.Fallback(), fmt.Errorf("evaluate boolean flag %q: %w", flag.Key(), err)
	}
	if detail.Reason.GetKind() == ldreason.EvalReasonError {
		return flag.Fallback(), fmt.Errorf("evaluate boolean flag %q: %s", flag.Key(), detail.Reason.GetErrorKind())
	}

	return value, nil
}

// BoolFlagOverride returns whether a flag was successfully evaluated. Callers
// with different legacy defaults can distinguish an explicit false from a fallback.
func (c *Client) BoolFlagOverride(ctx context.Context, flag BoolFlag, contexts ...ldcontext.Context) (bool, bool) {
	if c.ld == nil {
		return false, false
	}
	value, detail, err := c.ld.BoolVariationDetailCtx(ctx, flag.Key(), mergeContexts(ctx, c.allContexts(ctx, contexts)), flag.Fallback())

	return value, err == nil && !detail.IsDefaultValue()
}

func (c *Client) JSONFlag(ctx context.Context, flag JSONFlag, contexts ...ldcontext.Context) ldvalue.Value {
	return getFlag(ctx, c.ld, c.ld.JSONVariationCtx, flag, c.allContexts(ctx, contexts))
}

func (c *Client) WatchJSONFlag(ctx context.Context, flag JSONFlag, contexts ...ldcontext.Context) (<-chan interfaces.FlagValueChangeEvent, func()) {
	if c.ld == nil {
		ch := make(chan interfaces.FlagValueChangeEvent)
		close(ch)

		return ch, func() {}
	}

	listener := c.ld.GetFlagTracker().AddFlagValueChangeListener(
		flag.Key(),
		mergeContexts(ctx, c.allContexts(ctx, contexts)),
		flag.Fallback(),
	)

	return listener, func() {
		c.ld.GetFlagTracker().RemoveFlagValueChangeListener(listener)
	}
}

// WatchFlag delivers on every change to the flag's configuration, whatever
// value any one context evaluates to, so a caller whose evaluations differ by
// context re-evaluates each of them on a change; changes that arrive while
// one is pending fold into it. The returned function ends the delivery and
// closes the channel.
func (c *Client) WatchFlag(key string) (<-chan struct{}, func()) {
	changes := make(chan struct{}, 1)
	if c.ld == nil {
		close(changes)

		return changes, func() {}
	}

	events := c.ld.GetFlagTracker().AddFlagChangeListener()
	go func() {
		defer close(changes)
		for event := range events {
			if event.Key != key {
				continue
			}
			select {
			case changes <- struct{}{}:
			default:
			}
		}
	}()

	return changes, func() { c.ld.GetFlagTracker().RemoveFlagChangeListener(events) }
}

func (c *Client) IntFlag(ctx context.Context, flag IntFlag, contexts ...ldcontext.Context) int {
	return getFlag(ctx, c.ld, c.ld.IntVariationCtx, flag, c.allContexts(ctx, contexts))
}

// IntFlagWithError uses the fallback only when no flag value is available.
// Invalid values and other evaluation failures are returned as errors.
func (c *Client) IntFlagWithError(ctx context.Context, flag IntFlag, contexts ...ldcontext.Context) (int, error) {
	value, _, err := c.IntFlagWithSource(ctx, flag, contexts...)

	return value, err
}

// IntFlagWithSource also reports whether LaunchDarkly supplied the value,
// even when it equals the fallback. Missing and not-yet-ready flags return
// the fallback with served=false and no error.
func (c *Client) IntFlagWithSource(ctx context.Context, flag IntFlag, contexts ...ldcontext.Context) (value int, served bool, err error) {
	if c.ld == nil {
		return flag.Fallback(), false, nil
	}
	value, detail, err := c.ld.IntVariationDetailCtx(ctx, flag.Key(), mergeContexts(ctx, c.allContexts(ctx, contexts)), flag.Fallback())
	switch detail.Reason.GetErrorKind() {
	case ldreason.EvalErrorFlagNotFound, ldreason.EvalErrorClientNotReady:
		return flag.Fallback(), false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("evaluate integer flag %q: %w", flag.Key(), err)
	}
	if detail.Reason.GetKind() == ldreason.EvalReasonError {
		return 0, false, fmt.Errorf("evaluate integer flag %q: %s", flag.Key(), detail.Reason.GetErrorKind())
	}
	if !detail.Value.IsInt() {
		return 0, false, fmt.Errorf("flag %q must be an integer", flag.Key())
	}

	return value, true, nil
}

// IntFlagOverride returns the flag's value and whether LaunchDarkly served it.
// On a failed evaluation — a client in LaunchDarkly's offline mode or not yet
// initialised, a value of the wrong type — the value is the fallback and the
// second result is false, so a caller can tell a served value from one equal
// to the fallback. A key the environment does not define counts as served at
// the fallback: nobody has chosen a value, which is what the fallback stands
// for, and an environment that never creates the flag is not failing. The
// keyless client (the package's offline store) serves every NewIntFlag flag
// at its fallback, which counts as served too.
func (c *Client) IntFlagOverride(ctx context.Context, flag IntFlag, contexts ...ldcontext.Context) (int, bool) {
	if c.ld == nil {
		return flag.Fallback(), false
	}
	value, detail, err := c.ld.IntVariationDetailCtx(ctx, flag.Key(), mergeContexts(ctx, c.allContexts(ctx, contexts)), flag.Fallback())
	if detail.Reason.GetErrorKind() == ldreason.EvalErrorFlagNotFound {
		return flag.Fallback(), true
	}

	return value, err == nil && !detail.IsDefaultValue()
}

func (c *Client) StringFlag(ctx context.Context, flag StringFlag, contexts ...ldcontext.Context) string {
	return getFlag(ctx, c.ld, c.ld.StringVariationCtx, flag, c.allContexts(ctx, contexts))
}

// StringFlagOverride returns the value and whether the client supplied a
// variation, distinguishing a configured fallback value from a failed evaluation.
func (c *Client) StringFlagOverride(ctx context.Context, flag StringFlag, contexts ...ldcontext.Context) (string, bool) {
	if c.ld == nil || !c.ld.Initialized() {
		return flag.Fallback(), false
	}
	value, detail, err := c.ld.StringVariationDetailCtx(ctx, flag.Key(), mergeContexts(ctx, c.allContexts(ctx, contexts)), flag.Fallback())
	if err != nil {
		logger.L().Warn(ctx, "error evaluating flag", zap.Error(err), zap.String("flag", flag.Key()))
	}

	return value, err == nil && !detail.IsDefaultValue()
}

type typedFlag[T any] interface {
	Key() string
	Fallback() T
}

func getFlag[T any](
	ctx context.Context,
	ld *ldclient.LDClient,
	getFromLaunchDarkly func(ctx context.Context, key string, context ldcontext.Context, defaultVal T) (T, error),
	flag typedFlag[T],
	contexts []ldcontext.Context,
) T {
	if ld == nil {
		logger.L().Info(ctx, "LaunchDarkly client is not initialized, returning fallback")

		return flag.Fallback()
	}

	// A client kept on an initialization timeout fails every evaluation with
	// ErrClientNotInitialized until its stream connects. That is expected, so
	// it serves the fallback without a warning on each read.
	if !ld.Initialized() {
		return flag.Fallback()
	}

	value, err := getFromLaunchDarkly(ctx, flag.Key(), mergeContexts(ctx, contexts), flag.Fallback())
	if err != nil {
		logger.L().Warn(ctx, "error evaluating flag", zap.Error(err), zap.String("flag", flag.Key()))
	}

	return value
}

func (c *Client) Close(ctx context.Context) error {
	if c.ld == nil {
		return nil
	}

	err := c.ld.Close()
	if err != nil {
		logger.L().Error(ctx, "Error during launch-darkly client shutdown", zap.Error(err))

		return err
	}

	return nil
}

// allContexts puts the process identity before the contexts of one
// evaluation: mergeContexts lets a later context of the same kind win, so a
// caller that names a service explicitly overrides the process default.
func (c *Client) allContexts(ctx context.Context, contexts []ldcontext.Context) []ldcontext.Context {
	var all []ldcontext.Context
	if c.deploymentEnvironment != "" {
		all = append(all, DeploymentEnvironmentContext(c.deploymentEnvironment))
	}
	if c.serviceName != "" {
		all = append(all, ServiceContext(c.serviceName))
	}
	for _, provider := range c.contextProviders {
		all = append(all, provider(ctx))
	}

	return append(all, contexts...)
}
