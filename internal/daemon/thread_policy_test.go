package daemon

import (
	"testing"
	"time"

	"github.com/sdougbrown/whinny/internal/store"
)

type policyLink struct {
	*fakeLink
	ttl int
}

func (l policyLink) OwnThreadWatch() (bool, int, bool) { return true, l.ttl, true }
func TestThreadPolicy(t *testing.T) {
	for _, name := range []string{"persistent", "ttlDefault", "ttlClamp", "onRoot", "refreshNotDuplicate", "autoSubscribeOff", "defaultUnchanged"} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			d, _ := testDaemon(t)
			ttl, want := 30, 30
			switch name {
			case "ttlDefault":
				ttl, want = 0, DefaultSubscribeTTL
			case "ttlClamp":
				ttl, want = store.MaxTTLSeconds+1, store.MaxTTLSeconds
			case "defaultUnchanged":
				want = DefaultSubscribeTTL
			case "autoSubscribeOff":
				if err := d.store.SetMeta(ctx, MetaAutoSubscribe, MetaAutoSubscribeOff); err != nil {
					t.Fatal(err)
				}
			}
			if name != "defaultUnchanged" {
				d.link = policyLink{newFakeLink(), ttl}
			}
			ev := msgEvent("r1", "u9", "hello", 1)
			ev.Msg.ReplyTo = "T"
			thread := "T"
			if name == "onRoot" {
				ev.Msg.ReplyTo = ""
				thread = ev.Msg.MessageID
			}
			ev.Wake = "mention"
			send := func() {
				if _, err := d.handleMessage(ctx, ev, d.autoSubscribe(ctx)); err != nil {
					t.Fatal(err)
				}
			}
			send()
			if name == "refreshNotDuplicate" {
				d.clock.(*fakeClock).Advance(time.Second)
				ev.Unordered = true
				ev.EventID = "b"
				send()
			}
			ws, err := d.store.ListWatches(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if name == "autoSubscribeOff" {
				if len(ws) != 0 {
					t.Fatal(ws)
				}
				return
			}
			if len(ws) != 1 || ws[0].ThreadID != thread || ws[0].ExpiresAt != d.now().Unix()+int64(want) || ws[0].Once == nil || *ws[0].Once != (name == "defaultUnchanged") {
				t.Fatalf("unexpected follow: %+v", ws)
			}
		})
	}
}
