package daemon

import (
	"context"
	"errors"
	"log"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sdougbrown/whinny/internal/store"
	"github.com/sdougbrown/whinny/internal/transport"
)

type reportingLink struct {
	*fakeLink
	calls     chan []transport.Tail
	result    chan error
	stopped   chan struct{}
	failStart bool
}

func (l *reportingLink) Events(ctx context.Context) (<-chan LinkEvent, error) {
	if l.failStart {
		select {
		case <-l.calls:
			return nil, errors.New("startup")
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return l.events, nil
}
func (l *reportingLink) SetTails(ctx context.Context, tails []transport.Tail) error {
	select {
	case l.calls <- tails:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-l.result:
		if err != nil && err.Error() == "panic" {
			panic(err)
		}
		return err
	case <-ctx.Done():
		close(l.stopped)
		return ctx.Err()
	}
}
func openState(t *testing.T) (*store.Store, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "state.db")
	st, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	return st, path
}
func TestReporter(t *testing.T) {
	for _, name := range []string{"start", "emptyFirst", "startupRecovers", "startupKeepsFailing", "cliAdd", "ownThread", "expiry", "unchanged", "errorRetries", "panicRetries", "revertAfterError", "cancelOnRunReturn", "eventsStartFails", "sharedEligibility"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			st, _ := openState(t)
			clock := newFakeClock()
			poll := newTestTicker()
			cfg := baseCfg()
			link := &reportingLink{newFakeLink(), make(chan []transport.Tail), make(chan error, 1), make(chan struct{}), name == "eventsStartFails"}
			add := func(w store.Watch) string {
				t.Helper()
				v, err := st.AddWatch(ctx, w, 60, clock.Now())
				if err != nil {
					t.Fatal(err)
				}
				return v.ID
			}
			pattern := store.Watch{RoomID: "r1", Kind: "pattern", Pattern: "foo"}
			room := transport.Tail{RoomID: "r1", Room: true}
			thread := transport.Tail{RoomID: "r2", ThreadID: "T"}
			var first []transport.Tail
			switch name {
			case "start":
				add(store.Watch{RoomID: "r2", Kind: "edge", ReplyTo: "T"})
				add(store.Watch{RoomID: "r2", Kind: "thread", ThreadID: "T"})
				add(pattern)
				first = []transport.Tail{room, thread}
			case "expiry":
				add(pattern)
				first = []transport.Tail{room}
			case "sharedEligibility":
				cfg.Mode = ModeShared
				add(pattern)
				add(store.Watch{RoomID: "r2", Kind: "subscription", ThreadID: "T", Owner: "cb"})
				if err := st.SetMeta(ctx, MetaDeliveryPrefix+"cb", "true"); err != nil {
					t.Fatal(err)
				}
				first = []transport.Tail{thread}
			}
			done := make(chan error, 1)
			go func() {
				done <- Run(ctx, cfg, Deps{Link: link, Store: st, Deliver: newFakeDeliverer(), Now: clock.Now, Ticker: func(d time.Duration) Ticker {
					if d == 5*time.Second {
						return poll
					}
					return newTestTicker()
				}})
			}()
			expect := func(want ...transport.Tail) {
				t.Helper()
				select {
				case got := <-link.calls:
					if !slices.Equal(got, want) {
						t.Fatalf("got %v want %v", got, want)
					}
				case err := <-done:
					t.Fatalf("early exit %v", err)
				case <-ctx.Done():
					t.Fatal("missing report")
				}
			}
			if !link.failStart {
				expect(first...)
			}
			switch name {
			case "startupRecovers", "startupKeepsFailing":
				var logs strings.Builder
				previous := log.Writer()
				defer log.SetOutput(previous)
				log.SetOutput(&logs)
				failure := errors.New("not_found")
				link.result <- failure
				poll.fire()
				expect()
				want := 0
				if name == "startupKeepsFailing" {
					want = 1
					for range 3 {
						link.result <- failure
						poll.fire()
						expect()
					}
				}
				link.result <- nil
				add(pattern)
				poll.fire()
				expect(room)
				log.SetOutput(previous)
				if got := strings.Count(logs.String(), "daemon: set tails: not_found"); got != want {
					t.Fatalf("got %d startup errors, want %d: %s", got, want, &logs)
				}
			case "cliAdd", "errorRetries", "panicRetries", "revertAfterError":
				link.result <- nil
				id := add(pattern)
				poll.fire()
				expect(room)
				if name != "cliAdd" {
					failure := "retry"
					if name == "panicRetries" {
						failure = "panic"
					}
					link.result <- errors.New(failure)
					if name == "revertAfterError" {
						if err := st.DeleteWatch(ctx, id); err != nil {
							t.Fatal(err)
						}
						poll.fire()
						expect()
					} else {
						poll.fire()
						expect(room)
					}
				}
			case "expiry":
				clock.Advance(time.Minute)
				link.result <- nil
				poll.fire()
				expect()
			case "unchanged":
				link.result <- nil
				poll.fire()
				select {
				case <-link.calls:
					t.Fatal("repeated unchanged set")
				case <-time.After(50 * time.Millisecond):
				}
			case "ownThread":
				ev := msgEvent("r2", "u9", "hi", 1)
				ev.Msg.ReplyTo = "T"
				handled := make(chan error, 1)
				ev.Handled = func(err error) { handled <- err }
				link.push(ev)
				select {
				case err := <-handled:
					if err != nil {
						t.Fatal(err)
					}
				case <-ctx.Done():
					t.Fatal("reader blocked by observer")
				}
				link.result <- nil
				expect(thread)
			}
			close(link.events)
			select {
			case err := <-done:
				if (err != nil) != link.failStart {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal("Run did not stop reporter")
			}
			if name == "cancelOnRunReturn" || link.failStart {
				select {
				case <-link.stopped:
				default:
					t.Fatal("observer still running")
				}
			}
		})
	}
}
