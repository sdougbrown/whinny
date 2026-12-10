package guard

import (
	"context"
	"time"

	"github.com/sdougbrown/whinny/store"
)

// RateState is the persistence needed by a store-backed bucket.
type RateState interface {
	TakeRateToken(context.Context, int, time.Time) (bool, time.Duration, error)
	RateState(context.Context) (float64, time.Time, error)
	SetRateState(context.Context, float64, time.Time) error
}

// State is the persistence needed by Send.
type State interface {
	RateState
	GetBreaker(context.Context) (store.Breaker, error)
	SetBreaker(context.Context, store.Breaker) error
	QuietUntil(context.Context) (int64, error)
	BumpPostFailures(context.Context) (int, error)
	ResetPostFailures(context.Context) error
}

// FixedRate returns a rate source for Send with a fixed per-minute limit.
func FixedRate(perMinute int) func() (int, error) {
	return func() (int, error) { return perMinute, nil }
}
