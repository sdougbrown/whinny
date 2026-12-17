package daemon

import (
	"cmp"
	"context"
	"fmt"
	"log"
	"slices"
	"time"

	"github.com/sdougbrown/whinny/internal/transport"
	"github.com/sdougbrown/whinny/internal/watch"
)

const TailPollInterval = 5 * time.Second

func (d *daemon) notifyTails() {
	select {
	case d.tailChanges <- struct{}{}:
	default:
	}
}

func (d *daemon) reportTails(ctx context.Context, observer transport.TailObserver, tick Ticker) {
	defer tick.Stop()
	var confirmed, failed []transport.Tail
	first, dirty := true, false
	// The transport may still be establishing its Events subscription.
	startupPolls := 2
	for ctx.Err() == nil {
		tails, err := d.activeTails(ctx)
		if err != nil {
			log.Printf("daemon: list tails: %v", err)
		} else if first || dirty || !slices.Equal(confirmed, tails) {
			if err := setTails(ctx, observer, tails); err == nil {
				confirmed, first, dirty = tails, false, false
			} else if !first || startupPolls == 0 {
				if !dirty || !slices.Equal(failed, tails) {
					log.Printf("daemon: set tails: %v", err)
				}
				failed, dirty = tails, true
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C():
			if startupPolls > 0 {
				startupPolls--
			}
		case <-d.tailChanges:
		}
	}
}

func setTails(ctx context.Context, observer transport.TailObserver, tails []transport.Tail) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("observer panic: %v", p)
		}
	}()
	return observer.SetTails(ctx, tails)
}

func (d *daemon) activeTails(ctx context.Context) ([]transport.Tail, error) {
	ws, err := d.store.ListWatches(ctx)
	if err != nil {
		return nil, err
	}
	now := d.now().Unix()
	tails := make([]transport.Tail, 0, len(ws))
	eligible := map[string]bool{}
	for _, w := range ws {
		if w.ExpiresAt <= now {
			continue
		}
		ok, seen := eligible[w.Owner]
		if !seen {
			ok = d.eligibleWatch(ctx, w)
			eligible[w.Owner] = ok
		}
		if !ok {
			continue
		}
		tail := transport.Tail{RoomID: w.RoomID}
		switch w.Kind {
		case watch.KindPattern:
			tail.Room = true
		case watch.KindEdge:
			tail.ThreadID = w.ReplyTo
		case watch.KindSubscription, watch.KindThread:
			tail.ThreadID = w.ThreadID
		default:
			continue
		}
		tails = append(tails, tail)
	}
	slices.SortFunc(tails, func(a, b transport.Tail) int {
		return cmp.Or(cmp.Compare(a.RoomID, b.RoomID), cmp.Compare(a.ThreadID, b.ThreadID))
	})
	return slices.Compact(tails), nil
}
