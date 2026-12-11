package guard_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/sdougbrown/whinny/guard"
	"github.com/sdougbrown/whinny/store"
)

func TestPublicStateGuardsSendsAcrossReopen(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.db")
	st, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1800000000, 0)
	if err := st.SetQuietUntil(ctx, now.Add(time.Hour).Unix()); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st, err = store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	called := 0
	send := func() (guard.Denial, error) {
		return guard.Send(ctx, st, guard.FixedRate(1), func() time.Time { return now }, func() (error, bool) { called++; return nil, false })
	}
	if d, err := send(); err != nil || d.Kind != guard.KindRefusedQuiet || called != 0 {
		t.Fatalf("quiet: %+v, %v, calls %d", d, err, called)
	}
	if err := st.SetQuietUntil(ctx, 0); err != nil {
		t.Fatal(err)
	}
	if d, err := send(); err != nil || d.Kind != "" || called != 1 {
		t.Fatalf("send: %+v, %v, calls %d", d, err, called)
	}
	if d, err := send(); err != nil || d.Kind != guard.KindRefusedRateLimit || called != 1 {
		t.Fatalf("rate: %+v, %v, calls %d", d, err, called)
	}
}
