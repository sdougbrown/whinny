// Package store opens the persistent state used by guarded sends.
package store

import (
	"context"
	"time"

	internalstore "github.com/sdougbrown/whinny/internal/store"
)

// Breaker is the persisted send-path breaker latch.
type Breaker = internalstore.Breaker

// State is the persistent state used by guarded sends.
type State interface {
	Close() error
	GetBreaker(context.Context) (Breaker, error)
	SetBreaker(context.Context, Breaker) error
	ClearBreaker(context.Context) error
	BumpPostFailures(context.Context) (int, error)
	ResetPostFailures(context.Context) error
	QuietUntil(context.Context) (int64, error)
	SetQuietUntil(context.Context, int64) error
	TakeRateToken(context.Context, int, time.Time) (bool, time.Duration, error)
	RateState(context.Context) (float64, time.Time, error)
	SetRateState(context.Context, float64, time.Time) error
}

// Open opens the state database at path, creating it if needed.
func Open(path string) (State, error) {
	return internalstore.Open(path)
}
