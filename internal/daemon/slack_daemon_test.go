package daemon

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/sdougbrown/whinny/internal/slacklink"
	"github.com/sdougbrown/whinny/internal/store"
	"github.com/sdougbrown/whinny/internal/transport"
	"github.com/sdougbrown/whinny/wake"
)

// fakeSlackAPI plays the Web API endpoints the Slack link calls,
// including apps.connections.open (the Socket Mode open call shares
// the one base URL).
func newFakeSlackAPI(t *testing.T, wsURL, history string) *httptest.Server {
	t.Helper()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/auth.test":
			w.Write([]byte(`{"ok":true,"user_id":"U9","bot_id":"B1"}`))
		case "/apps.connections.open":
			w.Write([]byte(`{"ok":true,"url":"` + wsURL + `"}`))
		case "/conversations.list":
			w.Write([]byte(`{"ok":true,"channels":[{"id":"C1","name":"general"}]}`))
		case "/conversations.history":
			w.Write([]byte(`{"ok":true,"messages":[` + history + `]}`))
		default:
			w.Write([]byte(`{"ok":false,"error":"not_mocked"}`))
		}
	}))
	t.Cleanup(ts.Close)
	return ts
}

// fakeSlackWS plays the Socket Mode WebSocket endpoint; the accepted
// connection is delivered to the test.
type fakeSlackWS struct {
	url  string
	conn chan *websocket.Conn
}

func newFakeSlackWS(t *testing.T) *fakeSlackWS {
	t.Helper()
	f := &fakeSlackWS{conn: make(chan *websocket.Conn, 4)}
	wsTS := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		f.conn <- c
	}))
	t.Cleanup(wsTS.Close)
	f.url = "ws" + strings.TrimPrefix(wsTS.URL, "http")
	return f
}

// push sends one events_api envelope over the connection.
func (f *fakeSlackWS) push(t *testing.T, c *websocket.Conn, id string, payload map[string]any) {
	t.Helper()
	raw, _ := json.Marshal(payload)
	env := map[string]any{"type": "events_api", "envelope_id": id, "payload": json.RawMessage(raw)}
	data, _ := json.Marshal(env)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Write(ctx, websocket.MessageText, data); err != nil {
		t.Fatalf("write frame: %v", err)
	}
}

// waitWatchNote polls until a watch with the given note exists.
func waitWatchNote(t *testing.T, st *store.Store, note string) store.Watch {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		ws, err := st.ListWatches(context.Background())
		if err == nil {
			for _, w := range ws {
				if w.Note == note {
					return w
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("watch %q never appeared (watches %+v, err %v)", note, ws, err)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestSlackSelfIDReachesDaemon runs the daemon over the Slack path with
// an empty config self: the resolved id (from auth.test) must reach the
// daemon's copy so the firebreak and the evaluation both see it.
func TestSlackSelfIDReachesDaemon(t *testing.T) {
	ws := newFakeSlackWS(t)
	api := newFakeSlackAPI(t, ws.url, `{"user":"U1","text":"<@U9> history owner","ts":"1700000000.000010"}, {"user":"U1","bot_id":"B2","text":"<@U9> history bot","ts":"1700000000.000020"}`)

	cfg := Config{
		Agent:     "squire",
		Transport: TransportSlack,
		Self:      wake.Self{}, // empty: the daemon must resolve it
		Owner:     "U1",
		Peers:     wake.Peers{"U1": {Name: "Named Owner"}},
		ExecCmd:   []string{"true"},
	}
	dlv := newFakeDeliverer()
	clock := newFakeClock()
	ticker := newTestTicker()
	st, err := store.Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { st.Close() })
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, cfg, Deps{
			Store:   st,
			Deliver: dlv,
			Clock:   clock,
			Now:     clock.Now,
			Ticker:  func(time.Duration) Ticker { return ticker },
			Wait:    func(time.Duration) {},
			Open:    slacklink.OpenTransport, Settings: transport.Settings{BotToken: "xoxb-test", AppToken: "xapp-test", SlackBaseURL: api.URL, Listen: true},
		})
	}()

	// Wait for the socket to connect (the daemon is live).
	var conn *websocket.Conn
	select {
	case conn = <-ws.conn:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for the socket to connect")
	}

	deliveryIndex := 0
	assertDelivery := func(wantText, wantTrust string) Envelope {
		t.Helper()
		select {
		case <-dlv.nowc:
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for delivery")
		}
		dlv.mu.Lock()
		env := dlv.got[deliveryIndex].env
		dlv.mu.Unlock()
		deliveryIndex++
		header, _, _ := strings.Cut(env.Text, "\n")
		if env.From != "U1" || !strings.Contains(header, ` kind=mention `) || !strings.Contains(header, ` from=U1 `) || !strings.Contains(header, ` name="Named Owner" trust=`+wantTrust+"]") || !strings.Contains(env.Text, wantText) {
			t.Errorf("delivery = %+v, want mention %q from U1, name Named Owner, trust %s", env, wantText, wantTrust)
		}
		return env
	}
	assertDelivery("history owner", "owner")
	assertDelivery("history bot", "bot")

	// Firebreak: a self-post (the bot's own bot_message, with a
	// thread_ts) arms a thread subscription only when the daemon's
	// self id matches the resolved id.
	ws.push(t, conn, "e1", map[string]any{
		"type": "message", "channel": "C1", "bot_id": "B1",
		"subtype": "bot_message", "text": "my post",
		"ts": "1700000000.000100", "thread_ts": "1700000000.000050",
	})
	w := waitWatchNote(t, st, "my thread post")
	if w.Kind != "subscription" {
		t.Errorf("watch kind = %q, want subscription", w.Kind)
	}

	// Evaluation: an app_mention is attributed to the bot's user id;
	// it wakes only when the daemon's self id is the resolved id.
	ws.push(t, conn, "e2", map[string]any{
		"type": "app_mention", "channel": "C1", "user": "U1",
		"text": "<@U9> do the thing", "ts": "1700000000.000200",
		"thread_ts": "1700000000.000050",
	})
	env := assertDelivery("do the thing", "owner")
	if env.Data["thread_id"] != "1700000000.000050" || !strings.Contains(env.Text, " thread_id=1700000000.000050") {
		t.Errorf("missing thread root: %+v", env)
	}
	ws.push(t, conn, "e3", map[string]any{
		"type": "app_mention", "channel": "C1", "user": "U1", "bot_id": "B2",
		"text": "<@U9> live bot", "ts": "1700000000.000300",
	})
	assertDelivery("live bot", "bot")

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("Run = %v, want nil", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("daemon did not shut down")
	}
}

func TestSlackReplyObserver(t *testing.T) {
	ws := newFakeSlackWS(t)
	api := newFakeSlackAPI(t, ws.url, "")
	st, err := store.Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	seen := make(chan LinkEvent, 8)
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, Config{Agent: "events", Mode: ModeShared, Transport: TransportSlack,
			ExecCmd: []string{"true"},
			// Self is left empty so the daemon resolves it from the fake
			// auth.test ("U9"); Peers names one peer bot the firebreak
			// must skip.
			Peers: wake.Peers{"UPEER": wake.Peer{Name: "peer", IsBot: true}}},
			Deps{Store: st, Deliver: newFakeDeliverer(), Open: slacklink.OpenTransport, Settings: transport.Settings{BotToken: "xoxb-test", AppToken: "xapp-test", SlackBaseURL: api.URL, Listen: true},
				ObserveReply: func(ev LinkEvent) { seen <- ev }})
	}()
	var conn *websocket.Conn
	select {
	case conn = <-ws.conn:
	case <-time.After(5 * time.Second):
		t.Fatal("missing socket")
	}
	ws.push(t, conn, "edit", map[string]any{"type": "message", "channel": "C1", "subtype": "message_changed",
		"message": map[string]any{"ts": "1700000000.000150", "thread_ts": "1700000000.000050", "user": "U1"}})
	for _, item := range []struct{ id, ts, root, sender, bot string }{
		{"e1", "1700000000.000100", "", "U1", ""},
		{"e2", "1700000000.000200", "1700000000.000050", "", "B1"},
		{"e3", "1700000000.000300", "1700000000.000050", "", "B2"},
		{"bot-user", "1700000000.000350", "1700000000.000050", "UBOT", "B2"},
		// self-reply: the resolved self id ("U9") must not be observed.
		{"self-reply", "1700000000.000600", "1700000000.000050", "U9", ""},
		// peer-reply: a peer bot in cfg.Peers must not be observed.
		{"peer-reply", "1700000000.000700", "1700000000.000050", "UPEER", ""},
		{"later-root", "1700000000.000900", "", "U1", ""},
		{"e4", "1700000000.000400", "1700000000.000050", "U1", ""},
		{"e5", "1700000000.000400", "1700000000.000050", "U1", ""},
		{"e6", "1700000000.000500", "1700000000.000060", "U1", ""},
		// sentinel: a non-self, non-peer reply that is observable; its
		// observation is the barrier proving the events before it
		// (including the self and peer replies) passed the firebreak.
		{"sentinel", "1700000000.000800", "1700000000.000050", "U1", ""},
	} {
		ws.push(t, conn, item.id, map[string]any{"type": "message", "channel": "C1",
			"ts": item.ts, "thread_ts": item.root, "user": item.sender, "bot_id": item.bot})
	}
	for _, want := range []string{"1700000000.000400", "1700000000.000500"} {
		select {
		case ev := <-seen:
			if ev.Msg.MessageID != want || ev.Msg.ReplyTo == "" {
				t.Fatalf("unexpected observed reply %+v; want %s", ev, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("missing %s", want)
		}
	}
	// Barrier: drain until the sentinel is observed; its observation
	// proves every earlier event passed the firebreak gate.
	collect := map[string]bool{}
	for !collect["1700000000.000800"] {
		select {
		case ev := <-seen:
			collect[ev.Msg.MessageID] = true
		case <-time.After(5 * time.Second):
			t.Fatalf("sentinel reply not observed (got %v)", collect)
		}
	}
	for _, ts := range []string{"1700000000.000600", "1700000000.000700"} {
		if collect[ts] {
			t.Fatalf("self/peer reply %s was observed; the firebreak must skip it", ts)
		}
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("daemon did not shut down")
	}
}
