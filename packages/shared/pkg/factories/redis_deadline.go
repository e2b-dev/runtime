package factories

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/redis/go-redis/extra/redisotel/v9"
	"github.com/redis/go-redis/v9"
)

// deadlinePoolSize is enough for the few operations that mark their contexts.
const deadlinePoolSize = 10

var errDeadlineTransaction = errors.New("a context from WithRedisDeadline does not support Redis transactions")

type redisDeadlineKey struct{}

// WithRedisDeadline makes the deadline of ctx, and of every context made from it, end
// an ordinary command, a script or an ordinary pipeline that waits for its reply. It
// needs a client from NewRedisClientWithDeadlines; on others they can last until the
// read timeout.
//
// It does not support transactions. WATCH, MULTI, EXEC, DISCARD, UNWATCH and
// transaction pipelines fail before they are sent. The exception is Watch on a cluster:
// it runs on the client of one node, which keeps the conflict check but not the
// deadline. Subscriptions do not keep the deadline either.
func WithRedisDeadline(ctx context.Context) context.Context {
	return context.WithValue(ctx, redisDeadlineKey{}, true)
}

// NewRedisClientWithDeadlines is NewRedisClient for a caller that marks some contexts
// with WithRedisDeadline. Their commands go to a second client on the same server, with
// ContextTimeoutEnabled and its own small pools. The other commands do not change.
// closeAll closes both clients, after the last command.
func NewRedisClientWithDeadlines(ctx context.Context, config RedisConfig) (client redis.UniversalClient, closeAll func() error, err error) {
	second := config
	second.ContextTimeoutEnabled, second.LazyConnect = true, true
	second.PoolSize, second.MinIdleConns = deadlinePoolSize, 1
	addr, err := redisAddr(config)
	if err != nil {
		return nil, nil, err
	}
	bounded, err := newRedisClient(ctx, second, []redisotel.MetricsOption{redisotel.WithPoolName(addr + "/deadline")})
	if err != nil {
		return nil, nil, fmt.Errorf("create the client that keeps deadlines: %w", err)
	}

	client, err = newRedisClient(ctx, config, nil, deadlineHook{client: bounded})
	if err != nil {
		return nil, nil, errors.Join(err, bounded.Close())
	}

	return client, func() error { return errors.Join(client.Close(), bounded.Close()) }, nil
}

// redisAddr is the host and port of the configured server, without what else its URL
// carries: a password in it must not reach a metric.
func redisAddr(config RedisConfig) (string, error) {
	if config.RedisClusterURL != "" {
		return config.RedisClusterURL, refuseCredentialsInAddress("cluster URL", config.RedisClusterURL)
	}
	opts, err := parseRedisURL(config.RedisURL)
	if err != nil {
		return "", err
	}

	return opts.Addr, nil
}

// deadlineHook sends the commands with a marked context to another client.
type deadlineHook struct {
	client redis.UniversalClient
}

func (h deadlineHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h deadlineHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if ctx.Value(redisDeadlineKey{}) == nil {
			return next(ctx, cmd)
		}
		if isTransactionCommand(cmd) {
			return errDeadlineTransaction
		}

		return h.client.Process(ctx, cmd)
	}
}

func (h deadlineHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		if ctx.Value(redisDeadlineKey{}) == nil {
			return next(ctx, cmds)
		}
		if slices.ContainsFunc(cmds, isTransactionCommand) {
			for _, cmd := range cmds {
				cmd.SetErr(errDeadlineTransaction)
			}

			return errDeadlineTransaction
		}
		pipe := h.client.Pipeline()
		for _, cmd := range cmds {
			if err := pipe.Process(ctx, cmd); err != nil {
				return err
			}
		}
		_, err := pipe.Exec(ctx)

		return err
	}
}

// isTransactionCommand finds the commands whose effect depends on their connection.
func isTransactionCommand(cmd redis.Cmder) bool {
	switch cmd.Name() {
	case "watch", "unwatch", "multi", "exec", "discard":
		return true
	default:
		return false
	}
}
