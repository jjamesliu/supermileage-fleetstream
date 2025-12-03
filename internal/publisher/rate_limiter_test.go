package publisher

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"
)

func TestNewPublishRateLimiterValidationAndUnlimitedMode(t *testing.T) {
	for _, target := range []float64{-1, math.NaN(), math.Inf(1), math.Inf(-1)} {
		if limiter, err := NewPublishRateLimiter(target, 1); err == nil || limiter != nil {
			t.Errorf("NewPublishRateLimiter(%v, 1) = (%v, %v), want validation error", target, limiter, err)
		}
	}
	if limiter, err := NewPublishRateLimiter(10, 0); err == nil || limiter != nil {
		t.Errorf("NewPublishRateLimiter(10, 0) = (%v, %v), want burst error", limiter, err)
	}
	limiter, err := NewPublishRateLimiter(0, 1)
	if err != nil || limiter != nil {
		t.Fatalf("unlimited limiter = (%v, %v), want nil limiter and no error", limiter, err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for i := 0; i < 100; i++ {
		if err := limiter.Wait(ctx); err != nil {
			t.Fatalf("unlimited Wait() = %v, want immediate bypass", err)
		}
	}
}

func TestPublishRateLimiterContextCancellation(t *testing.T) {
	limiter, err := NewPublishRateLimiter(1, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := limiter.Wait(context.Background()); err != nil { // consume the initial token
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	started := time.Now()
	go func() { done <- limiter.Wait(ctx) }()
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Wait() error = %v, want context.Canceled", err)
		}
		if elapsed := time.Since(started); elapsed > 300*time.Millisecond {
			t.Errorf("canceled Wait() took %s, want prompt cancellation", elapsed)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Wait() did not return after context cancellation")
	}
}

func TestPublishRateLimiterHonorsBurstAndRateWithTokenAccounting(t *testing.T) {
	const target = 20.0
	const burst = 1
	const submissions = 5
	limiter, err := NewPublishRateLimiter(target, burst)
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	for i := 0; i < submissions; i++ {
		if err := limiter.Wait(context.Background()); err != nil {
			t.Fatalf("Wait() for event %d: %v", i, err)
		}
	}
	elapsed := time.Since(started)
	wantMinimum := time.Duration(submissions-burst) * time.Second / time.Duration(target)
	if elapsed < wantMinimum*8/10 {
		t.Errorf("elapsed = %s, faster than expected rate/burst lower bound %s", elapsed, wantMinimum*8/10)
	}
	if elapsed > 2*time.Second {
		t.Errorf("elapsed = %s, exceeded tolerant scheduling bound", elapsed)
	}
}
