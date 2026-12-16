package daemon

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/sdougbrown/whinny/internal/store"
	"github.com/sdougbrown/whinny/internal/transport"
)

func TestUnordered(t *testing.T) {
	for _, name := range []string{"olderAfterNewer", "duplicate", "commitFailsRollsBack", "commitFailsNoFlush", "missingEventID", "prune", "sharedRepeatDocumented", "watchReadFails"} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			d, path := testDaemon(t)
			db, err := sql.Open("sqlite", path)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			exec := func(q string) {
				t.Helper()
				if _, err := db.Exec(q); err != nil {
					t.Fatal(err)
				}
			}
			ev := msgEvent("r1", "doug", "hi", 10)
			ev.EventID = "a"
			ev.Wake = "mention"
			ev.Unordered = true
			send := func() error {
				t.Helper()
				var calls int
				var result error
				ev.Handled = func(err error) { calls++; result = err }
				d.handleEvent(ctx, ev, true)
				if calls != 1 {
					t.Fatalf("Handled calls %d", calls)
				}
				return result
			}
			ok := func() {
				t.Helper()
				if err := send(); err != nil {
					t.Fatal(err)
				}
			}
			count := func(want int) {
				t.Helper()
				if n := d.dlv.(*fakeDeliverer).count(); n != want {
					t.Fatalf("got %d deliveries want %d", n, want)
				}
			}
			watch := func(once bool) {
				if _, err := d.store.AddWatch(ctx, store.Watch{RoomID: "r1", Owner: d.cfg.Agent, Kind: "pattern", Pattern: "hi", Once: &once}, 60, d.now()); err != nil {
					t.Fatal(err)
				}
			}
			switch name {
			case "olderAfterNewer":
				ok()
				ev.Cursor = 1
				ev.EventID = "b"
				ok()
				count(2)
				if c, err := d.store.GetCursor(ctx, "r1"); err != nil || c != 0 {
					t.Fatalf("cursor %v %v", c, err)
				}
			case "duplicate":
				ok()
				ev.Cursor++
				ok()
				count(1)
			case "commitFailsRollsBack", "commitFailsNoFlush":
				watch(true)
				if name == "commitFailsNoFlush" {
					if _, err := d.store.EnqueueWake(ctx, store.Wake{Agent: d.cfg.Agent, Payload: "waiting"}, d.now()); err != nil {
						t.Fatal(err)
					}
				}
				exec(`CREATE TRIGGER fail BEFORE DELETE ON watches BEGIN SELECT RAISE(ABORT,'stop'); END`)
				if send() == nil {
					t.Fatal("acknowledged failed commit")
				}
				count(0)
				if seen, err := d.store.Seen(ctx, "a"); err != nil || seen {
					t.Fatalf("seen=%v err=%v", seen, err)
				}
				if ws, err := d.store.ListWatches(ctx); err != nil || len(ws) != 1 {
					t.Fatal(ws, err)
				}
				exec("DROP TRIGGER fail")
				ok()
				if name == "commitFailsNoFlush" {
					count(2)
				} else {
					count(1)
				}
			case "missingEventID":
				ev.EventID = ""
				if !errors.Is(send(), transport.ErrInvalidEvent) {
					t.Fatal("missing invalid event error")
				}
				count(0)
			case "prune":
				ok()
				d.clock.(*fakeClock).Advance(7*24*time.Hour + time.Second)
				d.expireDue(ctx)
				ok()
				count(2)
			case "watchReadFails":
				exec("DROP TABLE watches")
				if send() == nil {
					t.Fatal("acknowledged failed read")
				}
				if seen, err := d.store.Seen(ctx, "a"); err != nil || seen {
					t.Fatal(seen, err)
				}
				count(0)
			case "sharedRepeatDocumented":
				d.cfg.Mode = ModeShared
				watch(false)
				out := path + ".hits"
				script := path + ".sh"
				if err := os.WriteFile(script, []byte("#!/bin/sh\necho x >> "+out+"\n"), 0700); err != nil {
					t.Fatal(err)
				}
				if err := d.store.SetMeta(ctx, MetaDeliveryPrefix+d.cfg.Agent, script); err != nil {
					t.Fatal(err)
				}
				exec(`CREATE TRIGGER fail BEFORE INSERT ON seen_events BEGIN SELECT RAISE(ABORT,'stop'); END`)
				ok()
				exec("DROP TRIGGER fail")
				ok()
				ok()
				if got, err := os.ReadFile(out); err != nil || string(got) != "x\nx\n" {
					t.Fatalf("callbacks %q %v", got, err)
				}
			}
		})
	}
}

type countingLink struct {
	*fakeLink
	replays int
}

func (c *countingLink) Replay(ctx context.Context, roomID string, after int64, limit int) ([]LinkEvent, error) {
	c.replays++
	return c.fakeLink.Replay(ctx, roomID, after, limit)
}

func TestUnorderedSeenSkipsAuthorLookup(t *testing.T) {
	ctx := t.Context()
	d, _ := testDaemon(t)
	ev := msgEvent("r1", "doug", "reply", 10)
	ev.Msg.ReplyTo = "5"
	ev.EventID = "a"
	ev.Unordered = true
	d.handleEvent(ctx, ev, true)
	link := &countingLink{fakeLink: newFakeLink()}
	d.link, d.hist = link, newHistoryCache(link)
	d.handleEvent(ctx, ev, true)
	if link.replays != 0 {
		t.Fatalf("redelivered event made %d history calls", link.replays)
	}
}

func TestUnorderedSharedDispatchOutsideLock(t *testing.T) {
	ctx := t.Context()
	d, path := testDaemon(t)
	d.cfg.Mode = ModeShared
	once := false
	if _, err := d.store.AddWatch(ctx, store.Watch{RoomID: "r1", Owner: d.cfg.Agent, Kind: "pattern", Pattern: "hi", Once: &once}, 60, d.now()); err != nil {
		t.Fatal(err)
	}
	started := path + ".started"
	script := path + ".sh"
	if err := os.WriteFile(script, []byte("#!/bin/sh\ntouch "+started+"\nsleep 2\n"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := d.store.SetMeta(ctx, MetaDeliveryPrefix+d.cfg.Agent, script); err != nil {
		t.Fatal(err)
	}
	ev := msgEvent("r1", "doug", "hi", 10)
	ev.EventID, ev.Unordered = "a", true
	done := make(chan struct{})
	go func() { d.handleEvent(ctx, ev, true); close(done) }()
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if _, err := os.Stat(started); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("callback never started")
		}
	}
	if !d.procMu.TryLock() {
		t.Fatal("owner callback ran while holding procMu")
	}
	d.procMu.Unlock()
	<-done
}
