//go:build linux

package handlers

import (
	"net/http"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
)

const CollectorExporterTimeout = 10 * time.Second

const defaultMaxInflightShadowWrites = 1024

type APIStore struct {
	logger          logger.Logger
	staleWarnLogger logger.Logger
	sandboxes       *sandbox.Map

	primaryClient  *http.Client
	shadowClient   *http.Client
	logWriteConfig *featureflags.LogWriteConfigResolver

	// shadowInflight bounds concurrent shadow forwards (best-effort, non-blocking
	// acquire; dropped when the resolved route limit is reached).
	shadowInflight atomic.Int64
}

func NewHyperloopStore(l logger.Logger, sandboxes *sandbox.Map, sandboxCollectorAddr string, featureFlags *featureflags.Client) *APIStore {
	staleWarnLogger := l.WithOptions(zap.WrapCore(func(core zapcore.Core) zapcore.Core {
		return zapcore.NewSamplerWithOptions(core, staleLogWarningInterval, 1, 0)
	}))
	primary := logger.NewCollectorTransport()
	// A slow POST must not make unrelated sandboxes wait for a connection.
	primary.MaxConnsPerHost = 0

	return &APIStore{
		logger:          l,
		staleWarnLogger: staleWarnLogger,
		sandboxes:       sandboxes,

		primaryClient:  &http.Client{Transport: primary, Timeout: CollectorExporterTimeout},
		shadowClient:   &http.Client{Transport: logger.NewShadowCollectorTransport(), Timeout: CollectorExporterTimeout},
		logWriteConfig: featureflags.NewLogWriteConfigResolver(featureFlags, featureflags.LogWriteDefaultsFromEnv(sandboxCollectorAddr)),
	}
}

func (h *APIStore) sendAPIStoreError(c *gin.Context, code int, message string) {
	apierrors.SendAPIStoreError(c, code, message)
}
