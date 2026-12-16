package daemon

import (
	"strings"
	"testing"

	"github.com/sdougbrown/whinny/internal/store"
)

func testDaemon(t *testing.T) (*daemon, string) {
	st, path := openState(t)
	link := newFakeLink()
	clock := newFakeClock()
	return &daemon{cfg: baseCfg().WithDefaults(), store: st, dlv: newFakeDeliverer(), link: link, hist: newHistoryCache(link), now: clock.Now, clock: clock}, path
}

func TestMessageDecision(t *testing.T) {
	for _, tc := range []struct {
		name, trigger, pattern, want string
		only, shared, consume        bool
	}{
		{"authoritative", "reply", "hi", "reply", true, false, true},
		{"unknown", "other", "hi", "mention", false, false, false},
		{"watchOnly", "", "hi", "watch", true, false, true},
		{"noHit", "", "other", "", true, false, false},
		{"full", "", "hi", "mention", false, false, false},
		{"shared", "reply", "hi", "watch", false, true, true},
		{"sharedPlainMention", "", "hi", "", false, true, false},
		{"sharedNoHit", "reply", "other", "", false, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			d, _ := testDaemon(t)
			if tc.shared {
				d.cfg.Mode = ModeShared
				if err := d.store.SetMeta(ctx, MetaDeliveryPrefix+d.cfg.Agent, "true"); err != nil {
					t.Fatal(err)
				}
			}
			_, err := d.store.AddWatch(ctx, store.Watch{RoomID: "r1", Kind: "pattern", Pattern: tc.pattern, Owner: d.cfg.Agent}, 60, d.now())
			if err != nil {
				t.Fatal(err)
			}
			ev := msgEvent("r1", "doug", "hi", 1, "u9")
			ev.Wake, ev.WatchOnly = tc.trigger, tc.only
			hits, _, err := d.processEvent(ctx, ev, true, "", false, nil)
			if err != nil {
				t.Fatal(err)
			}
			rows, err := d.store.DequeueWakes(ctx, d.cfg.Agent)
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, hit := range hits {
				got = append(got, hit.env.Text)
			}
			for _, row := range rows {
				got = append(got, decodePayload(row.Payload).Text)
			}
			if tc.want == "" && len(got) != 0 || tc.want != "" && (len(got) != 1 || !strings.Contains(got[0], "kind="+tc.want)) {
				t.Fatalf("got %v want %q", got, tc.want)
			}
			ws, err := d.store.ListWatches(ctx)
			if err != nil || (len(ws) == 0) != tc.consume {
				t.Fatalf("watches %v err %v", ws, err)
			}
		})
	}
}
