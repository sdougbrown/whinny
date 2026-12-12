package slackws

import (
	"context"
	"testing"
	"time"
)

func TestReactionWakePreservesEventID(t *testing.T) {
	ws := newWSServer(t)
	api := newOpenFake(t, ws.url)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := Connect(ctx, Options{AppToken: "xapp-test", BaseURL: api.ts.URL})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	conn := <-ws.conns
	e := envelope("envelope1", map[string]any{"type": "reaction_added", "user": "U1"})
	e["payload"].(map[string]any)["event_id"] = "Ev1"
	sendJSON(ctx, t, conn, e)
	var ack map[string]any
	readJSON(ctx, t, conn, &ack)
	ev := readEvent(ctx, t, c.Records())
	if ev.Type != "reaction_added" || ev.EventID != "Ev1" || ev.EnvelopeID != "envelope1" {
		t.Fatalf("event = %+v", ev)
	}
}
