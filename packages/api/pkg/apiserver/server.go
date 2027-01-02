package apiserver

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"buf.build/go/protovalidate"
	"github.com/getkin/kin-openapi/openapi3"
	"github.com/getkin/kin-openapi/openapi3filter"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	protovalidatemw "github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/protovalidate"
	middleware "github.com/oapi-codegen/gin-middleware"
	"github.com/redis/go-redis/v9"
	"github.com/riverqueue/river"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/cfg"
	sqlcdb "github.com/e2b-dev/infra/packages/api/internal/db/client"
	"github.com/e2b-dev/infra/packages/api/internal/handlers"
	customMiddleware "github.com/e2b-dev/infra/packages/api/internal/middleware"
	"github.com/e2b-dev/infra/packages/api/internal/middleware/idempotency"
	"github.com/e2b-dev/infra/packages/api/internal/middleware/ratelimit"
	"github.com/e2b-dev/infra/packages/api/internal/oauth"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator"
	"github.com/e2b-dev/infra/packages/api/internal/utils"
	"github.com/e2b-dev/infra/packages/api/pkg/apikeys"
	"github.com/e2b-dev/infra/packages/api/pkg/identity"
	"github.com/e2b-dev/infra/packages/api/pkg/sandboxes"
	"github.com/e2b-dev/infra/packages/api/pkg/templatebuilds"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/env"
	"github.com/e2b-dev/infra/packages/shared/pkg/factories"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	e2bgrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc"
	placementpb "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/sandbox/placement"
	proxygrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/proxy"
	"github.com/e2b-dev/infra/packages/shared/pkg/httpserver"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	sbxlogger "github.com/e2b-dev/infra/packages/shared/pkg/logger/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/logs"
	sharedmiddleware "github.com/e2b-dev/infra/packages/shared/pkg/middleware"
	metricsMiddleware "github.com/e2b-dev/infra/packages/shared/pkg/middleware/otel/metrics"
	tracingMiddleware "github.com/e2b-dev/infra/packages/shared/pkg/middleware/otel/tracing"
	"github.com/e2b-dev/infra/packages/shared/pkg/mtls"
	"github.com/e2b-dev/infra/packages/shared/pkg/openapispec"
	"github.com/e2b-dev/infra/packages/shared/pkg/removedroutes"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	sharedutils "github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

const (
	serviceName        = "orchestration-api"
	maxMultipartMemory = 1 << 23 // 8 MiB
	maxUploadLimit     = 1 << 24 // 16 MiB

	maxReadHeaderTimeout = 5 * time.Second
	maxReadTimeout       = 10 * time.Second
	// maxWriteTimeout must exceed cfg.RequestTimeout so the request context
	// cancels before the server's write deadline kills the connection.
	maxWriteTimeout = 75 * time.Second
	// Fails to compile when cfg.RequestTimeout reaches maxWriteTimeout.
	_ = uint(maxWriteTimeout - cfg.RequestTimeout - 1)

	// This timeout should be > 600 (GCP LB upstream idle timeout) to prevent race condition
	// https://cloud.google.com/load-balancing/docs/https#timeouts_and_retries%23:~:text=The%20load%20balancer%27s%20backend%20keepalive,is%20greater%20than%20600%20seconds
	idleTimeout = 620 * time.Second

	defaultPort = 80

	// shutdownDrainWait is how long /health returns 503 before we begin
	// stopping the HTTP listener, giving the load balancer time to drain
	// us off active backends.
	shutdownDrainWait = 15 * time.Second

	// shutdownTimeout caps how long s.Shutdown waits for in-flight
	// requests to complete. Must be >= cfg.RequestTimeout so a request, that
	// arrived before load balancer stopped sending new traffic,
	// has its full deadline to finish
	// (e.g. a slow sandbox pause / snapshot RPC).
	//
	// Also caps grpc.Server.GracefulStop. After this we
	// fall back to Stop() so a stuck stream cannot block the process
	// past Nomad's kill_timeout.
	shutdownTimeout = cfg.RequestTimeout + 5*time.Second

	// pprofShutdownTimeout is a best-effort bound for pprof drain.
	pprofShutdownTimeout = 5 * time.Second
)

// Options are what a binary built on the api passes to Run.
type Options struct {
	// StartLimit applies an additional limit to new executions across projects.
	StartLimit *orchestrator.StartLimit
	// APIKeyEventProducer optionally writes transactional key change notifications.
	APIKeyEventProducer apikeys.EventProducer
	// ConfigureOutbox registers additional workers and queues before startup.
	ConfigureOutbox func(*river.Workers, map[string]river.QueueConfig) error
	// Version, CommitSHA and ExpectedMigrationTimestamp are the binary's
	// build stamps.
	Version                    string
	CommitSHA                  string
	ExpectedMigrationTimestamp string
	// Runtime receives the api's runtime once its internal gRPC server exists
	// and before the api serves (optional), and returns what shutdown closes
	// after the api's gRPC listeners stopped taking requests, nil for
	// nothing. An error fails the start.
	Runtime func(ctx context.Context, rt Runtime) (func(context.Context) error, error)
	// ManagedImageSources lists builder sources available to admin builds. Empty disables all.
	ManagedImageSources []string
	// EnrichSandboxEgress can replace the egress and IAM sent at sandbox start.
	// Network updates use only the resulting egress.
	EnrichSandboxEgress func(ctx context.Context, sbx *SandboxEgress)
	// Internal RPC guards run after service mTLS has established the peer.
	InternalUnaryGuard  grpc.UnaryServerInterceptor
	InternalStreamGuard grpc.StreamServerInterceptor
}

// StartLimit configures a soft limit on running executions across projects.
type StartLimit = orchestrator.StartLimit

type SandboxEgress = orchestrator.SandboxEgress

// APIKeyPublishResult is the durable outcome of a queued key page.
type APIKeyPublishResult = apikeys.PublishResult

// Runtime is what Options.Runtime receives: the api's internal gRPC server,
// for services of its own, and the clients the api runs on.
type Runtime struct {
	// PublishAPIKeys queues one ordered page of active API key events.
	PublishAPIKeys func(context.Context, uuid.UUID) (APIKeyPublishResult, error)
	// LookupActiveAPIKey loads a hash by project ID and key ID from the primary.
	// It returns pgx.ErrNoRows for absent keys or deleted projects. Never log the hash.
	LookupActiveAPIKey func(context.Context, uuid.UUID, uuid.UUID) (string, error)
	InternalGRPC       *grpc.Server
	Tel                *telemetry.Client
	Logger             logger.Logger
	FeatureFlags       *featureflags.Client
	// LookupAPIKeyProject validates a key using the API's auth store and
	// returns its owning project and an HTTP status code.
	LookupAPIKeyProject func(context.Context, string) (string, int)
	// MTLS is the api's mutual TLS process, for a service's own client hops.
	MTLS *mtls.Process
	// Sandboxes is the api's sandbox lifecycle, answering as the REST API does
	// for a team the caller has verified.
	Sandboxes sandboxes.Service
	// Identity resolves the public API's credentials as the REST API
	// does.
	Identity identity.Service
	// TemplateBuilds runs template builds for a team the caller has
	// verified.
	TemplateBuilds templatebuilds.Service
}

func NewGinServer(ctx context.Context, config cfg.Config, tel *telemetry.Client, l logger.Logger, apiStore *handlers.APIStore, adminJWTVerifier *auth.JWKSVerifier, redisClient redis.UniversalClient, ff *featureflags.Client, swagger *openapi3.T) *http.Server {
	// Rendered before the servers are cleared below, so the served document
	// keeps them.
	openAPISpec, err := openapispec.Handler(swagger)
	if err != nil {
		l.Fatal(ctx, "failed to render the OpenAPI document", zap.Error(err))
	}

	// Clear out the servers array in the swagger spec, that skips validating
	// that server names match. We don't know how this thing will be run.
	swagger.Servers = nil

	r := gin.New()
	// Use the raw (percent-encoded) URL path for route matching so that encoded slashes (%2F)
	// in path params are treated as part of the segment, not as path separators.
	// This is needed for template IDs that contain namespace/alias (e.g. "team-slug/my-template").
	// Param values are still unescaped before reaching handlers (UnescapePathValues defaults to true).
	r.UseRawPath = true

	r.Use(gin.Recovery())

	r.Use(
		// We use custom otel gin middleware because we want to log 4xx errors in the otel
		sharedmiddleware.ExcludeRoutes(
			tracingMiddleware.Middleware(tel.TracerProvider, serviceName), //nolint:contextcheck // TODO: fix this later
			"/health",
			"/sandboxes/:sandboxID/refreshes",
			"/templates/:templateID/builds/:buildID/logs",
			"/templates/:templateID/builds/:buildID/status",
		),
		sharedmiddleware.IncludeRoutes(
			metricsMiddleware.Middleware(tel.MeterProvider, serviceName), //nolint:contextcheck // TODO: fix this later
			"/sandboxes",
			"/sandboxes/:sandboxID",
			"/sandboxes/:sandboxID/pause",
			"/sandboxes/:sandboxID/connect",
			"/sandboxes/:sandboxID/resume",
			"/sandboxes/:sandboxID/snapshots",
			"/v2/sandboxes",
			"/v2/sandboxes/:sandboxID/connect",
		),
		customMiddleware.LabelMetricsWithTeam(),
		sharedmiddleware.LoggingMiddleware(l, sharedmiddleware.Config{ //nolint:contextcheck // ctx is captured before c.Next() intentionally to avoid seeing child context cancellations from inner middleware
			TimeFormat:   time.RFC3339Nano,
			UTC:          true,
			DefaultLevel: zap.InfoLevel,
			Skipper: func(c *gin.Context) bool {
				switch c.FullPath() {
				case "/health",
					"/sandboxes/:sandboxID/refreshes",
					"/templates/:templateID/builds/:buildID/logs",
					"/templates/:templateID/builds/:buildID/status":
					return true
				}

				return false
			},
			Context: func(c *gin.Context) []zapcore.Field {
				if teamInfo, ok := auth.GetTeamInfo(c); ok {
					return []zapcore.Field{logger.WithTeamID(teamInfo.ID.String())}
				}

				return nil
			},
		}),
		gin.Recovery(),
		sharedmiddleware.RequestTimeout(cfg.RequestTimeout), //nolint:contextcheck // Gin middleware sets context via c.Request.WithContext
	)

	r.Use(customMiddleware.CORS())

	// Removed routes are registered before the OpenAPI validator middleware
	// (which rejects paths missing from the spec) so old clients get a clear
	// 410 instead of a 404.
	for _, route := range removedroutes.Routes {
		r.Handle(route.Method, route.GinPath(), func(c *gin.Context) {
			apierrors.SendAPIStoreError(c, http.StatusGone, route.Message)
		})
	}

	// The spec does not declare its own document, so it is registered before
	// the validator, like the removed routes.
	r.GET(openapispec.Path, openAPISpec)
	r.HEAD(openapispec.Path, openAPISpec)

	// Create a team API Key auth validator
	AuthenticationFunc := auth.CreateAuthenticationFunc(
		[]auth.Authenticator{
			auth.NewApiKeyAuthenticator(apiStore.GetTeamFromAPIKey),
			auth.NewProjectTokenAuthenticator(apiStore.GetTeamFromProjectToken),
			auth.NewAuthProviderBearerAuthenticator(apiStore.GetUserIDFromAuthProviderToken),
			auth.NewAuthProviderTeamAuthenticator(apiStore.GetTeamFromAuthProviderToken),
			auth.NewAdminApiKeyAuthenticator(config.AdminToken),
			auth.NewAdminJWTAuthenticator(adminJWTVerifier),
			auth.NewAdminTeamAuthenticator(apiStore.GetTeamFromAdminToken),
		},
		metricsMiddleware.SetProcessingStartTime,
	)

	// Use our validation middleware to check all requests against the
	// OpenAPI schema.
	r.Use(
		customMiddleware.ReadRequestBody(maxUploadLimit),
		middleware.OapiRequestValidatorWithOptions(swagger,
			&middleware.Options{
				// Nothing reads the decoded body; don't hold it for the whole request.
				DiscardValidatedValue: true,
				ErrorHandler: func(c *gin.Context, message string, fallbackStatusCode int) {
					// Override the status code provided by the oapi-codegen/gin-middleware as that is always set to 400 or 404.
					statusCode := max(c.Writer.Status(), fallbackStatusCode)
					utils.ErrorHandler(c, message, statusCode)
				},
				MultiErrorHandler: utils.MultiErrorHandler,
				Options: openapi3filter.Options{
					AuthenticationFunc: customMiddleware.WithAPIGroup(AuthenticationFunc),
					// Handle multiple errors as MultiError type
					MultiError: true,
				},
			}),
	)

	r.Use(customMiddleware.AltUsedMiddleware(config.ProjectControlPlaneHostDomain, config.ProjectDataPlaneHostDomain))

	r.Use(customMiddleware.InitLaunchDarklyContext)

	limiter := ratelimit.NewLimiter(redisClient)
	rateLimitMiddleware, err := ratelimit.Middleware(limiter, ratelimit.Config{FailOpen: true}, ff, tel.MeterProvider, l) //nolint:contextcheck // Gin middleware gets context from the request.
	if err != nil {
		l.Fatal(ctx, "failed to create rate limit middleware", zap.Error(err))
	}
	r.Use(rateLimitMiddleware)

	// A deleted project keeps its team row, so management writes naming it are
	// refused before they reach a handler.
	r.Use(customMiddleware.RefuseDeletedProject(apiStore.IsProjectDeleted)) //nolint:contextcheck // Gin middleware gets context from the request.

	// Limit a banned team, which only an admin request resolves, to reads and
	// deletes. Same ordering constraint as below.
	r.Use(customMiddleware.EnforceBannedTeam())
	// Deny blocked teams on every mutating route unless allowlisted in
	// EnforceBlockedTeam. Must run after auth (which populates team info on
	// the gin context) and before the handlers.
	r.Use(apiStore.FailBlockedTemplateStart, customMiddleware.EnforceBlockedTeam())
	// Deny a read-only member every route that changes something. Same
	// ordering constraint as above.
	r.Use(customMiddleware.EnforceReadOnlyMember())
	r.Use(idempotency.Middleware(redisClient, ff)) //nolint:contextcheck // Gin middleware gets context from the request.

	// We now register our store above as the handler for the interface
	api.RegisterHandlersWithOptions(r, apiStore, api.GinServerOptions{
		ErrorHandler: func(c *gin.Context, err error, statusCode int) {
			utils.ErrorHandler(c, err.Error(), statusCode)
		},
	})

	r.MaxMultipartMemory = maxMultipartMemory

	s := &http.Server{
		Handler: r,

		// Configure request timeouts.
		ReadHeaderTimeout: maxReadHeaderTimeout,
		ReadTimeout:       maxReadTimeout,
		WriteTimeout:      maxWriteTimeout,

		// Configure timeouts to be greater than the proxy timeouts.
		IdleTimeout: idleTimeout,

		// BaseContext is the parent of every incoming request's r.Context().
		// It MUST NOT be derived from a context that the serve goroutines
		// (HTTP/gRPC) cancel on exit: s.Shutdown stops the listener, the
		// serve goroutine returns, and its `defer serveErrCancel()` fires
		// while in-flight requests (sandbox pause/snapshot/delete) are
		// still running. Per-request deadlines come from middleware.
		BaseContext: func(net.Listener) context.Context { return ctx },
	}

	return s
}

// Run starts the api and exits the process when it stops.
func Run(opts Options) {
	os.Exit(run(opts))
}

func run(opts Options) int {
	commitSHA, expectedMigrationTimestamp, serviceVersion := opts.CommitSHA, opts.ExpectedMigrationTimestamp, opts.Version
	ctx, cancel := context.WithCancelCause(context.Background()) // root context
	// Cancelling with ErrServerShuttingDown as the cause lets the request
	// middleware tell a request cut by teardown (this cancel propagating
	// through http.Server BaseContext) apart from a client disconnect, so the
	// former is not logged/recorded as a 499 client-closed request.
	defer cancel(sharedmiddleware.ErrServerShuttingDown)

	// TODO: additional improvements to signal handling/shutdown:
	//   - provide access to root context in the signal handling
	//     context so request scoped work can start background tasks
	//     without needing to make an unattached context.
	//   - provide mechanism to inform shutdown that background
	//     work has completed (waitgroup, counter, etc.) to avoid
	//     exiting early.

	var port int
	flag.IntVar(&port, "port", defaultPort, "Port for test HTTP server")
	flag.Parse()

	serviceInstanceID := uuid.New().String()
	nodeID := env.GetNodeID()

	tel, err := telemetry.NewWithOptions(ctx, nodeID, serviceName, commitSHA, serviceVersion, serviceInstanceID, telemetry.WithDeltaTemporality())
	if err != nil {
		logger.L().Fatal(ctx, "failed to create metrics exporter", zap.Error(err))
	}
	e2bgrpc.StartChannelzSampler(ctx)
	defer func() {
		err := tel.Shutdown(ctx)
		if err != nil {
			log.Printf("telemetry shutdown:%v\n", err)
		}
	}()

	l := sharedutils.Must(logger.NewLogger(logger.LoggerConfig{
		ServiceName:   serviceName,
		IsInternal:    true,
		IsDebug:       env.IsDebug(),
		Cores:         []zapcore.Core{logger.GetOTELCore(tel.LogsProvider, serviceName)},
		EnableConsole: true,
	}))
	defer l.Sync()
	logger.ReplaceGlobals(ctx, l)

	sbxLoggerInternal := sbxlogger.NewLogger(
		ctx,
		tel.LogsProvider,
		sbxlogger.SandboxLoggerConfig{
			ServiceName:      serviceName,
			IsInternal:       true,
			CollectorAddress: env.LogsCollectorAddress(),
		},
	)
	defer sbxLoggerInternal.Sync()
	sbxlogger.SetSandboxLoggerInternal(sbxLoggerInternal)

	// Register Go runtime metric callbacks (goroutines, heap, GC, etc.)
	if err := tel.StartRuntimeInstrumentation(); err != nil {
		l.Warn(ctx, "failed to start runtime instrumentation", zap.Error(err))
	}

	// Convert the string expectedMigrationTimestamp  to a int64
	expectedMigration, err := strconv.ParseInt(expectedMigrationTimestamp, 10, 64)
	if err != nil {
		// If expectedMigrationTimestamp is not set, we set it to 0
		l.Warn(ctx, "Failed to parse expected migration timestamp", zap.Error(err))
		expectedMigration = 0
	}

	config, err := cfg.Parse()
	if err != nil {
		fields := []zap.Field{zap.Error(err)}
		if condition, ok := cfg.ParseFailureCondition(err); ok {
			fields = append(fields, zap.String("config_failure_condition", string(condition)))
		}

		logger.L().Fatal(ctx, "Error parsing config", fields...)
	}

	err = sqlcdb.CheckMigrationVersion(ctx, config.PostgresConnectionString, expectedMigration)
	if err != nil {
		l.Fatal(ctx, "failed to check migration version", zap.Error(err))
	}

	l.Info(ctx, "Starting API service...", zap.String("commit_sha", commitSHA), logger.WithServiceInstanceID(serviceInstanceID))

	swagger, err := api.GetSwagger()
	if err != nil {
		// this will call os.Exit: defers won't run, but none
		// need to yet. Change this if this is called later.
		l.Error(ctx, "Error loading swagger spec", zap.Error(err))

		return 1
	}

	var cleanupFns []func(context.Context) error
	var logDrains []func(context.Context) error
	var closeLogRouting func(context.Context) error
	// closeRedis runs after every cleanup function has returned: they still
	// use Redis while they stop.
	var closeRedis func() error
	exitCode := &atomic.Int32{}
	cleanupOp := func() {
		// some cleanup functions do work that requires a context. passing shutdown a
		// specific context here so that all timeout configuration is in one place.
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		defer func() {
			if closeRedis == nil {
				return
			}
			if err := closeRedis(); err != nil {
				exitCode.Add(1)
				l.Error(ctx, "Closing the Redis client failed", zap.Error(err))
			}
		}()

		start := time.Now()
		// doing shutdown in parallel to avoid
		// unintentionally: creating shutdown ordering
		// effects.
		cwg := &sync.WaitGroup{}
		count := 0
		for idx := range cleanupFns {
			if cleanup := cleanupFns[idx]; cleanup != nil {
				cwg.Add(1)
				count++
				go func(
					op func(context.Context) error,
					idx int,
				) {
					defer cwg.Done()
					if err := op(ctx); err != nil {
						exitCode.Add(1)
						l.Error(ctx, "Cleanup operation error", zap.Int("index", idx), zap.Error(err))
					}
				}(cleanup, idx)

				cleanupFns[idx] = nil
			}
		}
		if count == 0 {
			l.Info(ctx, "no cleanup operations")

			return
		}
		l.Info(ctx, "Running cleanup operations", zap.Int("count", count))
		cwg.Wait() // this doesn't have a timeout
		l.Info(ctx, "Cleanup operations completed", zap.Int("count", count), zap.Duration("duration", time.Since(start)))
	}
	cleanup := sync.OnceFunc(func() {
		if err := sbxlogger.DrainAfter(ctx, cleanupOp, logDrains...); err != nil {
			l.Warn(ctx, "sandbox log drain did not finish", zap.Error(err))
		}
		if closeLogRouting != nil {
			if err := closeLogRouting(ctx); err != nil {
				exitCode.Add(1)
				l.Error(ctx, "closing feature flags failed", zap.Error(err))
			}
		}
	})
	defer cleanup()

	redisClient, closeClients, err := factories.NewRedisClientWithDeadlines(ctx, factories.RedisConfig{
		RedisURL:         config.RedisURL,
		RedisClusterURL:  config.RedisClusterURL,
		RedisTLSCABase64: config.RedisTLSCABase64,
		RedisTLSEnabled:  config.RedisTLSEnabled,
		RedisPassword:    config.RedisPassword,
		PoolSize:         config.RedisPoolSize,
	})
	if err != nil {
		logger.L().Fatal(ctx, "Initializing Redis client", zap.Error(err))
	}
	closeRedis = closeClients

	featureFlags, err := featureflags.NewClient(config.DeploymentEnvironment, serviceName, serviceVersion, featureflags.WithStartOnInitTimeout())
	if err != nil {
		logger.L().Fatal(ctx, "failed to create feature flags client", zap.Error(err))
	}
	closeLogRouting = featureFlags.Close

	tlsProcess, err := mtls.NewProcess(ctx, tel.MeterProvider, featureFlags.StringReader(), l)
	if err != nil {
		l.Fatal(ctx, "failed to set up mutual TLS", zap.Error(err))
	}
	tlsConfig, err := newServiceTLS(tlsProcess, config.TLS, config.AnalyticsCollectorHost != "" && !config.AnalyticsCollectorTLS)
	if err != nil {
		l.Fatal(ctx, "invalid mutual TLS configuration", zap.Error(err))
	}
	if config.SchedulingAPIGrpcAddress != "" {
		tlsConfig.hops.Scheduling, err = newSchedulingHop(tlsProcess, config.TLS.Scheduling)
		if err != nil {
			l.Fatal(ctx, "invalid mutual TLS configuration for the scheduling hop", zap.Error(err))
		}
	}
	if config.ClusterServiceGrpcAddress != "" {
		tlsConfig.hops.ClusterService, err = mtls.ClusterServiceCredentials(tlsProcess, config.TLS.ClusterService, config.ClusterServiceGrpcAddress, env.IsLocal())
		if err != nil {
			l.Fatal(ctx, "invalid mutual TLS configuration for the cluster service hop", zap.Error(err))
		}
	}

	sbxLoggerExternal, drainSandboxLogs := sbxlogger.NewLoggerWithDrain(
		ctx,
		tel.LogsProvider,
		sbxlogger.SandboxLoggerConfig{
			ServiceName:      serviceName,
			IsInternal:       false,
			CollectorAddress: env.LogsCollectorAddress(),
			FeatureFlags:     featureFlags,
		},
	)
	logDrains = append(logDrains, drainSandboxLogs)
	sbxlogger.SetSandboxLoggerExternal(sbxLoggerExternal)

	// Create an instance of our handler which satisfies the generated interface
	//  (use the outer context rather than the signal handling
	//   context so it doesn't exit first.)
	apiStore := handlers.NewAPIStore(ctx, tel, redisClient, featureFlags, config, tlsConfig.hops, opts.EnrichSandboxEgress, opts.StartLimit)
	apiStore.ManagedImageSources = opts.ManagedImageSources
	cleanupFns = append(cleanupFns, apiStore.Close)

	apiStore.SetAPIKeyEventProducer(opts.APIKeyEventProducer)
	riverOutbox, err := apiStore.NewOutbox(l, opts.ConfigureOutbox)
	if err != nil {
		l.Error(ctx, "initializing the outbox", zap.Error(err))

		return 1
	}

	adminJWTVerifier, err := auth.NewJWKSVerifier(ctx, config.AdminAuthProvider, http.DefaultClient)
	if err != nil {
		l.Error(ctx, "initializing admin JWT verifier", zap.Error(err))

		return 1
	}
	if adminJWTVerifier == nil {
		l.Warn(ctx, "ADMIN_AUTH_PROVIDER_CONFIG is not configured; admin JWT requests will return 401")
	}

	grpcAddr := fmt.Sprintf("0.0.0.0:%d", config.APIInternalGrpcPort)
	grpcListener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", grpcAddr)
	if err != nil {
		l.Fatal(ctx, "failed to create proxy grpc listener", zap.Error(err))
	}

	placementCallers, err := mtls.ParseAllowList(config.TLS.PlacementAllow, mtls.WithoutWildcards())
	if err != nil {
		l.Fatal(ctx, "invalid placement caller allow-list", zap.Error(err))
	}
	validator, err := protovalidate.New()
	if err != nil {
		l.Fatal(ctx, "failed to create request validator", zap.Error(err))
	}
	// The placement calls carry the caller's deadline; the proxy's resume
	// on the same listener must not be bounded by a server ceiling.
	internalOptions := append(grpcTLSOptions(tlsConfig.internalGRPC),
		e2bgrpc.WithRecoveryHandler(func(any) error { return status.Error(codes.Internal, "internal error") }),
		e2bgrpc.WithUnaryInterceptors(protovalidatemw.UnaryServerInterceptor(validator)),
		// A sandbox create relayed over this listener carries a REST body of up to maxUploadLimit.
		e2bgrpc.WithMaxMessageSize(maxUploadLimit+1<<20),
		// A GetSandboxLogs reply carries a full logs page, which REST answers
		// whatever its size. Requests keep the limit above.
		e2bgrpc.WithMaxSendMessageSize(logs.MaxSandboxLogsPageMessageBytes),
	)
	if opts.InternalUnaryGuard != nil {
		internalOptions = append(internalOptions, e2bgrpc.WithUnaryInterceptors(opts.InternalUnaryGuard))
	}
	if opts.InternalStreamGuard != nil {
		internalOptions = append(internalOptions, e2bgrpc.WithStreamInterceptors(opts.InternalStreamGuard))
	}
	grpcServer := e2bgrpc.NewGRPCServer(tel, internalOptions...)
	internalHealth := registerInternalHealth(grpcServer)
	go func() {
		select {
		case <-ctx.Done():
		case <-apiStore.StartupReady():
			internalHealth.SetReady()
		}
	}()
	placementpb.RegisterSandboxPlacementServiceServer(grpcServer, apiStore.SandboxPlacementService(placementCallers))
	proxygrpc.RegisterSandboxServiceServer(grpcServer, handlers.NewSandboxService(apiStore, false, nil))
	if opts.Runtime != nil {
		closeRuntime, err := opts.Runtime(ctx, Runtime{
			InternalGRPC:        grpcServer,
			Tel:                 tel,
			Logger:              l,
			FeatureFlags:        featureFlags,
			LookupAPIKeyProject: apiStore.LookupAPIKeyProject,
			LookupActiveAPIKey:  apiStore.LookupActiveAPIKey,
			PublishAPIKeys:      apiStore.PublishAPIKeys,
			MTLS:                tlsProcess,
			Sandboxes:           handlers.NewSandboxesService(apiStore),
			Identity:            handlers.NewIdentityService(apiStore),
			TemplateBuilds:      handlers.NewTemplateBuildsService(apiStore),
		})
		if err != nil {
			l.Fatal(ctx, "failed to hand the runtime to the binary", zap.Error(err))
		}
		if closeRuntime != nil {
			cleanupFns = append(cleanupFns, closeRuntime)
		}
	}

	edgeGrpcAddr := fmt.Sprintf("0.0.0.0:%d", config.APIEdgeGrpcPort)
	edgeGrpcListener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", edgeGrpcAddr)
	if err != nil {
		l.Fatal(ctx, "failed to create edge proxy grpc listener", zap.Error(err))
	}

	edgeGrpcServer := e2bgrpc.NewGRPCServer(tel, grpcTLSOptions(tlsConfig.publicGRPC)...)
	clientProxyOAuthVerifier, err := oauth.NewVerifier(ctx, config.ClientProxyOIDCIssuerURL)
	if err != nil {
		l.Fatal(ctx, "failed to create client proxy OIDC verifier", zap.Error(err))
	}
	if !oauth.Configured(config.ClientProxyOIDCIssuerURL) && config.ClusterServiceGrpcAddress == "" {
		l.Warn(ctx, "client proxy authentication is not configured; edge proxy gRPC requests will be rejected")
	}
	if len(config.ResumeVerificationKMSVersions) > 0 || config.ResumeVerificationJWKS != "" {
		clientProxyOAuthVerifier, err = handlers.NewRegionalResumeVerifier(ctx, config.ResumeVerificationKMSVersions, config.ResumeVerificationJWKS, clientProxyOAuthVerifier)
		if err != nil {
			l.Fatal(ctx, "invalid regional resume verification keys", zap.Error(err))
		}
		if err := apiStore.RegisterResumeExchange(edgeGrpcServer); err != nil {
			l.Fatal(ctx, "configure regional resume exchange", zap.Error(err))
		}
	}
	proxygrpc.RegisterSandboxServiceServer(edgeGrpcServer, handlers.NewSandboxService(apiStore, true, clientProxyOAuthVerifier))

	httpInner, err := (&net.ListenConfig{}).Listen(ctx, "tcp", fmt.Sprintf("0.0.0.0:%d", port))
	if err != nil {
		l.Fatal(ctx, "failed to create http listener", zap.Error(err))
	}

	// Pass ctx so in-flight requests survive the serve goroutines' exit during graceful shutdown.
	s := NewGinServer(ctx, config, tel, l, apiStore, adminJWTVerifier, redisClient, featureFlags, swagger)
	httpListener := mtls.WrapHTTPServer(s, httpInner, tlsConfig.http, tlsConfig.httpHealthPaths)
	httpserver.ConfigureH2C(s)

	if err := riverOutbox.Start(ctx); err != nil {
		l.Error(ctx, "starting the outbox", zap.Error(err))

		return 1
	}

	// ////////////////////////
	//
	// Start the HTTP service

	// signalCtx is cancelled when the process receives SIGTERM/SIGINT.
	// It is the trigger for the shutdown watcher below.
	signalCtx, sigCancel := signal.NotifyContext(ctx, syscall.SIGTERM, syscall.SIGINT)
	defer sigCancel()

	// serveErrCtx is cancelled by any serve goroutine when it exits — both
	// on fatal Serve() error and on the normal "listener closed by Shutdown"
	// exit. The shutdown watcher selects on this so that any Serve error also
	// triggers the drain sequence.
	serveErrCtx, serveErrCancel := context.WithCancel(ctx)
	defer serveErrCancel()

	wg := &sync.WaitGroup{}

	// in the event of an unhandled panic *still* wait for the
	// HTTP service to terminate:
	defer wg.Wait()

	wg.Go(func() {
		// Signal sibling goroutines via serveErrCtx (NOT the root ctx) so
		// that a startup error or a normal Shutdown-triggered exit wakes
		// the shutdown watcher without aborting the drain.
		defer serveErrCancel()

		l.Info(ctx, "Http service starting", zap.Int("port", port))

		// Serve HTTP until shutdown.
		err := s.Serve(httpListener)

		switch {
		case errors.Is(err, http.ErrServerClosed):
			l.Info(ctx, "Http service shutdown successfully", zap.Int("port", port))
		case err != nil:
			exitCode.Add(1)
			l.Error(ctx, "Http service encountered error", zap.Int("port", port), zap.Error(err))
		default:
			// this probably shouldn't happen...
			l.Info(ctx, "Http service exited without error", zap.Int("port", port))
		}
	})

	wg.Go(func() {
		defer serveErrCancel()

		l.Info(ctx, "internal gRPC service starting", zap.Uint16("port", config.APIInternalGrpcPort))
		err := grpcServer.Serve(grpcListener)
		if err != nil {
			exitCode.Add(1)
			l.Error(ctx, "internal gRPC service encountered error", zap.Error(err))
		}
	})

	wg.Go(func() {
		defer serveErrCancel()

		l.Info(ctx, "edge gRPC service starting", zap.Uint16("port", config.APIEdgeGrpcPort))
		err := edgeGrpcServer.Serve(edgeGrpcListener)
		if err != nil {
			exitCode.Add(1)
			l.Error(ctx, "edge gRPC service encountered error", zap.Error(err))
		}
	})

	pprofServer := telemetry.NewPprofServer()

	wg.Go(func() {
		l.Info(ctx, "pprof server starting", zap.Int("port", telemetry.PprofPort()))

		if err := pprofServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			l.Error(ctx, "pprof server encountered error", zap.Error(err))
		}
	})

	wg.Go(func() {
		// Wake on signal OR on a serve goroutine exiting unexpectedly at
		// startup. Either way, run the full drain sequence.
		select {
		case <-signalCtx.Done():
			l.Info(ctx, "shutdown signal received, beginning graceful shutdown")
		case <-serveErrCtx.Done():
			l.Info(ctx, "serve goroutine exited, beginning graceful shutdown")
		}

		// Start returning 503s for health checks
		// to signal that the service is shutting down.
		// This is a bit of a hack, but this way we can properly propagate
		// the health status to the load balancer.
		apiStore.BeginDrain()
		internalHealth.Shutdown()

		// Stop the outbox now, alongside the drains below. A job still running
		// when the process exits stays running until River rescues it 45
		// minutes later, and a unique periodic job like the expiry sweep
		// blocks its own next runs until then. Its soft stop timeout cancels
		// running jobs well inside the pod's grace period, and a cancelled job
		// goes straight back to available for another replica. Jobs requests
		// enqueue while draining are only inserted, which works after Stop.
		outboxStopped := make(chan struct{})
		go func() {
			defer close(outboxStopped)
			outboxStopCtx, outboxStopCancel := context.WithTimeout(ctx, shutdownTimeout)
			defer outboxStopCancel()
			if err := riverOutbox.Stop(outboxStopCtx); err != nil {
				l.Error(ctx, "outbox shutdown error", zap.Error(err))
			}
		}()

		// Skip the delay in local environment for instant shutdown
		if !env.IsLocal() {
			time.Sleep(shutdownDrainWait)
		}

		// Drain HTTP, gRPC in parallel.
		drainWG := &sync.WaitGroup{}

		drainWG.Go(func() {
			httpShutdownCtx, httpShutdownCancel := context.WithTimeout(ctx, shutdownTimeout)
			defer httpShutdownCancel()
			if err := s.Shutdown(httpShutdownCtx); err != nil {
				exitCode.Add(1)
				l.Error(ctx, "Http service shutdown error", zap.Int("port", port), zap.Error(err))
			}
		})

		// Bounded gRPC stop: GracefulStop has no built-in deadline, so a
		// stuck stream would block past Nomad's kill_timeout. Fall back to
		// Stop() after the budget elapses.
		drainWG.Go(func() {
			internalHealth.StopWatches()
			if !e2bgrpc.GracefulStopWithTimeout(grpcServer, shutdownTimeout) {
				l.Warn(ctx, "internal gRPC forced stop after graceful timeout", zap.Duration("budget", shutdownTimeout))
			}
		})
		drainWG.Go(func() {
			if !e2bgrpc.GracefulStopWithTimeout(edgeGrpcServer, shutdownTimeout) {
				l.Warn(ctx, "edge gRPC forced stop after graceful timeout", zap.Duration("budget", shutdownTimeout))
			}
		})
		drainWG.Wait()

		// A pause outlives the request that started it and writes its snapshot
		// past the HTTP drain budget, so wait for it here: cleanup below closes
		// the database and Redis clients it is still using.
		if err := apiStore.Drain(ctx); err != nil {
			l.Error(ctx, "sandbox work did not finish before shutdown", zap.Error(err))
		}

		// Outbox jobs use the same clients, so they must have stopped before
		// the cleanup below closes them.
		<-outboxStopped

		// Drain pprof after, so that it is still available during the shutdown process for debugging if needed.
		pprofShutdownCtx, pprofCancel := context.WithTimeout(ctx, pprofShutdownTimeout)
		defer pprofCancel()
		if err := pprofServer.Shutdown(pprofShutdownCtx); err != nil {
			l.Error(ctx, "pprof server shutdown error", zap.Error(err))
		}
	})

	// wait for the HTTP service to complete shutting down first
	// before doing other cleanup, we're listening for the signal
	// termination in one of these background threads.
	wg.Wait()

	// call cleanup explicitly because defers (from above) do not
	// run on os.Exit.
	cleanup()

	// TODO: wait for additional work to coalesce
	//
	// currently we only wait for the HTTP handlers to return, and
	// then cancel the remaining context and run all of the
	// cleanup functions. Background go routines at this point
	// terminate. Would need to have a goroutine pool or worker
	// coordinator running to manage and track that work.

	// Exit, with appropriate code.
	return int(exitCode.Load())
}
