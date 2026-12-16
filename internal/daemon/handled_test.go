package daemon

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sdougbrown/whinny/internal/store"
	"github.com/sdougbrown/whinny/internal/transport"
	"github.com/sdougbrown/whinny/wake"
)

func TestLinkEventHandled(t *testing.T) {
	for _, name := range []string{"message", "duplicate", "filtered", "unknown", "reaction", "firebreak", "enqueue", "reaction_enqueue", "cursor", "cancelled", "replay", "shared", "nil"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			dir := t.TempDir()
			path := filepath.Join(dir, "state.db")
			st, err := store.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()
			db, err := sql.Open("sqlite", path)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			link := newFakeLink()
			clock := newFakeClock()
			dlv := newFakeDeliverer()
			d := daemon{cfg: baseCfg().WithDefaults(), store: st, link: link, hist: newHistoryCache(link), clock: clock, now: clock.Now, dlv: dlv}
			ev := LinkEvent{Kind: KindMessage, RoomID: "r1", Cursor: 1, Msg: wake.Msg{RoomID: "r1", MessageID: "m1", From: wake.From{UserID: "u1"}, Mentions: []string{"u9"}, Text: "deploy"}}
			want := 1
			sink := filepath.Join(dir, "hits")
			if name == "reaction" || name == "reaction_enqueue" || name == "firebreak" {
				ev.Kind = KindReaction
				ev.ReactionAuthorID = "u9"
				ev.Rec = &transport.ReactionsRecord{MessageID: "m1", Reactions: []transport.ReactionSet{{From: transport.From{UserID: "u1"}}}}
			}
			switch name {
			case "duplicate":
				if err := st.SetCursor(ctx, "r1", 1); err != nil {
					t.Fatal(err)
				}
				want = 0
			case "filtered":
				ev.Msg.Mentions = nil
				want = 0
			case "unknown":
				ev.Kind = "other"
				want = 0
			case "firebreak":
				ev.Rec.Reactions[0].From.UserID = "u9"
				want = 0
			case "cancelled":
				cancel()
				want = 0
			case "shared":
				d.cfg.Mode = ModeShared
				ev.Msg.Mentions = nil
				want = 0
				script := filepath.Join(dir, "callback")
				writeScript(t, script, "#!/bin/sh\necho hit >> "+sink+"\n")
				for _, owner := range []string{"alice", "bob"} {
					if err := st.SetMeta(ctx, MetaDeliveryPrefix+owner, script); err != nil {
						t.Fatal(err)
					}
					if _, err := st.AddWatch(ctx, store.Watch{RoomID: "r1", Owner: owner, Kind: "pattern", Pattern: "deploy"}, 3600, clock.Now()); err != nil {
						t.Fatal(err)
					}
				}
			case "cursor", "enqueue", "reaction_enqueue":
				table := "wake_queue"
				if name == "cursor" {
					table = "cursors"
				} else {
					want = 0
				}
				if _, err := db.Exec("CREATE TRIGGER fault BEFORE INSERT ON " + table + " BEGIN SELECT RAISE(FAIL, 'injected'); END"); err != nil {
					t.Fatal(err)
				}
			}
			calls := 0
			ev.Handled = func(err error) {
				calls++
				if strings.HasSuffix(name, "enqueue") && calls == 1 {
					if err == nil || !strings.Contains(err.Error(), "injected") {
						t.Errorf("enqueue error = %v", err)
					}
				} else if err != ctx.Err() {
					t.Errorf("Handled(%v), want %v", err, ctx.Err())
				}
				var n int
				if err := db.QueryRow("SELECT count(*) FROM wake_queue").Scan(&n); err != nil || n != want {
					t.Errorf("queued at callback = %d, %v; want %d", n, err, want)
				}
				if name == "shared" {
					if b, err := os.ReadFile(sink); err != nil || string(b) != "hit\nhit\n" {
						t.Errorf("dispatches at callback = %q, %v", b, err)
					}
				}
				if !d.procMu.TryLock() {
					t.Error("callback under procMu")
				} else {
					d.procMu.Unlock()
				}
			}
			expected := 1
			switch name {
			case "nil":
				ev.Handled = nil
				expected = 0
				d.handleEvent(ctx, ev, false)
			case "replay":
				link.history = []LinkEvent{ev}
				d.catchUp(ctx)
				want = 0
				d.handleEvent(ctx, ev, false)
				want = 1
				expected = 2
			default:
				d.handleEvent(ctx, ev, false)
			}
			if strings.HasSuffix(name, "enqueue") {
				if _, err := db.Exec("DROP TRIGGER fault"); err != nil {
					t.Fatal(err)
				}
				want = 1
				expected = 2
				d.handleEvent(ctx, ev, false)
			}
			if calls != expected || dlv.count() != want {
				t.Errorf("callbacks/deliveries = %d/%d, want %d/%d", calls, dlv.count(), expected, want)
			}
		})
	}
}
