package daemon

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sdougbrown/whinny/internal/store"
)

func TestCustomTransportRequiresResolvedIdentity(t *testing.T) {
	cfg := baseCfg().WithDefaults()
	cfg.Transport = "custom"
	cfg.Self.UserID = ""
	if err := cfg.Validate(); err != nil {
		t.Fatalf("custom transport validation: %v", err)
	}
	st, err := store.Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	err = Run(context.Background(), cfg, Deps{Store: st, Deliver: newFakeDeliverer(), Link: newFakeLink()})
	if err == nil || !strings.Contains(err.Error(), "self.user_id") {
		t.Fatalf("Run = %v, want missing identity error", err)
	}
}
