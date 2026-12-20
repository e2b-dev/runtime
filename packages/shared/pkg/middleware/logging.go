package middleware

import (
	"context"
	"errors"
	"net/http"
	"regexp"
	"time"

	"github.com/gin-gonic/gin"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
)

// Based on https://github.com/gin-contrib/zap

// Fn is a function to get zap fields from gin.Context
type Fn func(c *gin.Context) []zapcore.Field

// Skipper is a function to skip logs based on provided Context
type Skipper func(c *gin.Context) bool

type Config struct {
	TimeFormat      string
	UTC             bool
	SkipPaths       []string
	SkipPathRegexps []*regexp.Regexp
	Context         Fn
	DefaultLevel    zapcore.Level
	// Skipper indicates which logs should not be written. Optional.
	Skipper Skipper
}

// RouteTemplateOf is the route template the request matched, or a fixed
// placeholder when it matched none.
func RouteTemplateOf(c *gin.Context) string {
	if route := c.FullPath(); route != "" {
		return route
	}

	return "<unmatched route>"
}

// levelForStatus maps an HTTP status to the log level its access-log line is
// emitted at. 5xx is a server fault (Error). A 404 is the client asking for a
// route that does not exist; on a public endpoint that is dominated by bots and
// scanners probing paths like /.env or /HNAP1, so it is logged at Info to keep
// it out of the WARN stream that actionable 4xx (401/403/429/validation) use.
// Other 4xx stay at Warn. Anything below 400 uses the configured default.
func levelForStatus(status int, def zapcore.Level) zapcore.Level {
	switch {
	case status >= http.StatusInternalServerError:
		return zapcore.ErrorLevel
	case status == http.StatusNotFound:
		return zapcore.InfoLevel
	case status >= http.StatusBadRequest:
		return zapcore.WarnLevel
	default:
		return def
	}
}

// LoggingMiddleware writes one access log line per request. It names the
// route the request matched instead of its path, and records no query, so no
// value a client put in the URL is recorded.
func LoggingMiddleware(logger logger.Logger, conf Config) gin.HandlerFunc {
	skipPaths := make(map[string]bool, len(conf.SkipPaths))
	for _, path := range conf.SkipPaths {
		skipPaths[path] = true
	}

	return func(c *gin.Context) {
		ctx := c.Request.Context()
		start := time.Now()

		// Preserve this if any middleware modifies it; it decides only whether
		// the request is logged.
		path := c.Request.URL.Path
		c.Next()
		track := true

		if _, ok := skipPaths[path]; ok || (conf.Skipper != nil && conf.Skipper(c)) {
			track = false
		}

		if track && len(conf.SkipPathRegexps) > 0 {
			for _, reg := range conf.SkipPathRegexps {
				if !reg.MatchString(path) {
					continue
				}

				track = false

				break
			}
		}

		if track {
			end := time.Now()
			latency := end.Sub(start)
			if conf.UTC {
				end = end.UTC()
			}

			route := RouteTemplateOf(c)
			fields := []zapcore.Field{
				zap.String("method", c.Request.Method),
				zap.String("path", route),
				zap.String("user_agent", c.Request.UserAgent()),
				zap.Duration("latency", latency),
			}

			status := c.Writer.Status()
			cause := CancelCause(c)
			if errors.Is(cause, ErrRequestTimeout) {
				fields = append(fields, zap.Bool("request_timeout", true))
			} else if errors.Is(cause, context.Canceled) {
				status = StatusClientClosedRequest // 499
				fields = append(fields, zap.Bool("client_canceled", true))
			}

			fields = append(fields, zap.Int("status", status))
			if conf.TimeFormat != "" {
				fields = append(fields, zap.String("time", end.Format(conf.TimeFormat)))
			}

			if conf.Context != nil {
				fields = append(fields, conf.Context(c)...)
			}

			// Log errors if present
			if len(c.Errors) > 0 {
				errs := make([]error, 0, len(c.Errors))
				for _, e := range c.Errors {
					errs = append(errs, e.Err)
				}
				fields = append(fields, zap.Error(errors.Join(errs...)))
			}

			logger.Log(ctx, levelForStatus(status, conf.DefaultLevel), route, fields...)
		}
	}
}
