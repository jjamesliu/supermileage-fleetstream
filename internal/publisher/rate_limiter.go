package publisher

import (
	"context"
	"errors"
	"math"

	"golang.org/x/time/rate"
)

// PublishRateLimiter optionally limits the aggregate rate at which the
// simulator submits events to a Kafka publisher. A nil limiter means unlimited.
type PublishRateLimiter struct {
	limiter *rate.Limiter
}

// NewPublishRateLimiter validates a target rate and burst. A zero target
// returns nil so existing unpaced publishing bypasses the limiter entirely.
func NewPublishRateLimiter(eventsPerSecond float64, burst int) (*PublishRateLimiter, error) {
	if math.IsNaN(eventsPerSecond) || math.IsInf(eventsPerSecond, 0) || eventsPerSecond < 0 {
		return nil, errors.New("target events per second must be finite and nonnegative")
	}
	if burst <= 0 {
		return nil, errors.New("rate limit burst must be positive")
	}
	if eventsPerSecond == 0 {
		return nil, nil
	}
	return &PublishRateLimiter{limiter: rate.NewLimiter(rate.Limit(eventsPerSecond), burst)}, nil
}

// Wait blocks until one token is available or ctx is canceled. The nil case is
// intentionally a no-op for the default unlimited publishing mode.
func (l *PublishRateLimiter) Wait(ctx context.Context) error {
	if l == nil || l.limiter == nil {
		return nil
	}
	if ctx == nil {
		return errors.New("rate limit context must not be nil")
	}
	return l.limiter.Wait(ctx)
}
