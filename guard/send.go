package guard

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/sdougbrown/whinny/store"
)

const breakerTripThreshold = 5

// Send runs an admitted send and maintains its persisted rate and breaker state.
// The operation marks caller errors as skipCount; all other failures count.
func Send(ctx context.Context, st State, perMinute func() (int, error), now func() time.Time, operation func() (error, bool)) (Denial, error) {
	brk, err := st.GetBreaker(ctx)
	if err != nil {
		return Denial{}, fmt.Errorf("breaker: %w", err)
	}
	rate, err := perMinute()
	if err != nil {
		return Denial{}, err
	}
	until, err := st.QuietUntil(ctx)
	if err != nil {
		return Denial{}, fmt.Errorf("quiet: %w", err)
	}
	bucket := NewStoreBucket(st, rate)
	denial, denied := NewChain(Config{PerMinute: rate}).Evaluate(GuardInput{BreakerLatched: brk.Latched, BreakerReason: brk.Reason, Bucket: bucket, QuietUntil: until, Now: now()})
	trip := func() (Denial, bool) {
		n, err := st.BumpPostFailures(ctx)
		if err != nil {
			log.Printf("whinny: post-failure count: %v", err)
			return Denial{}, false
		}
		if n < breakerTripThreshold {
			return Denial{}, false
		}
		reason := fmt.Sprintf("%d consecutive bad send outcomes", n)
		if err := st.SetBreaker(ctx, store.Breaker{Latched: true, LatchedAt: now().Unix(), Reason: reason}); err != nil {
			log.Printf("whinny: breaker latch: %v", err)
			return Denial{}, false
		}
		return Denial{Kind: KindRefusedBreaker, Text: BreakerRefusalText(reason)}, true
	}
	if denied {
		if denial.Kind == KindRefusedRateLimit {
			if tripped, ok := trip(); ok {
				return tripped, nil
			}
		}
		return denial, nil
	}
	err, skipCount := operation()
	if err != nil {
		bucket.Refund()
		if !skipCount {
			if tripped, ok := trip(); ok {
				return tripped, nil
			}
		}
		return Denial{}, err
	}
	if err := st.ResetPostFailures(ctx); err != nil {
		log.Printf("whinny: post-failure reset: %v", err)
	}
	return Denial{}, nil
}
