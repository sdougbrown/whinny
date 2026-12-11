package daemon

import (
	"context"
	"log"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/sdougbrown/whinny/internal/store"
)

type startupLog struct{ connected atomic.Bool }

func (l *startupLog) Write(p []byte) (int, error) {
	if strings.Contains(string(p), "daemon: connected") {
		l.connected.Store(true)
	}
	return len(p), nil
}

type startupLink struct {
	*fakeLink
	onReplay func()
}

func (l startupLink) Replay(context.Context, string, int64, int) ([]LinkEvent, error) {
	l.onReplay()
	return nil, nil
}

func TestDaemonAnnouncesConnectionBeforeReplay(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	var logs startupLog
	previous := log.Writer()
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(previous) })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	replayed := false
	link := startupLink{fakeLink: newFakeLink(), onReplay: func() {
		replayed = true
		if !logs.connected.Load() {
			t.Error("replay began before daemon announced the connection")
		}
		cancel()
	}}
	if err := Run(ctx, baseCfg(), Deps{Link: link, Store: st, Deliver: newFakeDeliverer()}); err != nil {
		t.Fatal(err)
	}
	if !replayed {
		t.Fatal("startup did not request replay")
	}
}
