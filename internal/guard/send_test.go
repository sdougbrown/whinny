package guard

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/sdougbrown/whinny/internal/store"
)

func TestSendRefundsAndCountsOnlyFailedSends(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	now := func() time.Time { return t0 }
	rate := func() (int, error) { return 1, nil }
	failure := errors.New("failure")
	send := func(skip bool) (Denial, error) {
		return Send(ctx, st, rate, now, func() (error, bool) { return failure, skip })
	}
	if d, err := send(true); d.Kind != "" || !errors.Is(err, failure) {
		t.Fatalf("caller error: %+v, %v", d, err)
	}
	for i := 0; i < 4; i++ {
		if d, err := send(false); d.Kind != "" || !errors.Is(err, failure) {
			t.Fatalf("failure %d: %+v, %v", i, d, err)
		}
	}
	if d, err := Send(ctx, st, rate, now, func() (error, bool) { return nil, false }); d.Kind != "" || err != nil {
		t.Fatalf("success: %+v, %v", d, err)
	}
	for i := 0; i < 4; i++ {
		if d, err := Send(ctx, st, rate, now, func() (error, bool) { t.Fatal("rate denial ran operation"); return nil, false }); d.Kind != KindRefusedRateLimit || err != nil {
			t.Fatalf("rate denial %d: %+v, %v", i, d, err)
		}
	}
	if d, err := Send(ctx, st, rate, now, func() (error, bool) { t.Fatal("breaker ran operation"); return nil, false }); d.Kind != KindRefusedBreaker || err != nil {
		t.Fatalf("breaker: %+v, %v", d, err)
	}
	if d, err := Send(ctx, st, rate, now, func() (error, bool) { t.Fatal("latched breaker ran operation"); return nil, false }); d.Kind != KindRefusedBreaker || err != nil {
		t.Fatalf("latched breaker: %+v, %v", d, err)
	}
}
