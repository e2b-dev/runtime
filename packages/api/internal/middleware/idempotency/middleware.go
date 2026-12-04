package idempotency

import (
	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"

	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
)

type executorKey struct{}

const headerName = "Idempotency-Key"

// Middleware provides a route-gated executor after authentication and request admission.
func Middleware(client redis.UniversalClient, flags *featureflags.Client) gin.HandlerFunc {
	return middleware(&redisStore{client: client}, flags)
}

func middleware(store store, flags *featureflags.Client) gin.HandlerFunc {
	return func(c *gin.Context) {
		values := c.Request.Header[headerName]
		if len(values) == 0 {
			return
		}
		ctx := c.Request.Context()
		team, ok := auth.GetTeamInfo(c)
		if !ok || c.FullPath() == "" {
			return
		}
		routes := flags.JSONFlag(ctx, featureflags.APIIdempotencyRoutes)
		if !routes.GetByKey(c.Request.Method + " " + c.FullPath()).BoolValue() {
			return
		}

		e, apiErr := newExecutor(ctx, store, flags, team.ID.String(), values[0])
		if apiErr != nil {
			abort(c, apiErr)

			return
		}
		c.Set(executorKey{}, e)
	}
}
