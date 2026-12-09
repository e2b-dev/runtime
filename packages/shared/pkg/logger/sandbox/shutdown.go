package sbxlogger

import (
	"context"
	"errors"
	"time"
)

const shutdownDrainTimeout = 30 * time.Second

// DrainAfter starts the writers' deadline after the last producer has had a chance to log.
func DrainAfter(ctx context.Context, stopProducers func(), drains ...func(context.Context) error) error {
	stopProducers()
	deadline := time.Now().Add(shutdownDrainTimeout)
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()

	results := make(chan error, len(drains))
	for _, drain := range drains {
		go func() { results <- drain(ctx) }()
	}

	// A forced stop passes a canceled context; an empty writer can still finish cleanly.
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	var err error
	for range drains {
		select {
		case result := <-results:
			err = errors.Join(err, result)
		case <-timer.C:
			return errors.Join(err, context.DeadlineExceeded)
		}
	}

	return err
}
