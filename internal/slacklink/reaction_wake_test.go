package slacklink

import (
	"encoding/json"
	"testing"

	"github.com/sdougbrown/whinny/internal/slack/slackws"
	"github.com/sdougbrown/whinny/internal/transport"
)

func TestSlackReactionWakeMapping(t *testing.T) {
	l := &slackLink{}
	ev, ok := l.slackEvent(slackws.Event{Type: "reaction_added", EventID: "Ev1", Payload: json.RawMessage(`{"type":"reaction_added","user":"U1","reaction":"thumbsup","item":{"type":"message","channel":"C1","ts":"100.000001"},"item_user":"Ubot","event_ts":"200.000001"}`)})
	if !ok || ev.Kind != transport.KindReaction || ev.EventID != "Ev1" || ev.ReactionAuthorID != "Ubot" || ev.RoomID != "C1" || ev.Rec == nil {
		t.Fatalf("event = %+v, kept %v", ev, ok)
	}
	if ev.Rec.MessageID != "100.000001" || len(ev.Rec.Reactions) != 1 || ev.Rec.Reactions[0].From.UserID != "U1" || len(ev.Rec.Reactions[0].Emojis) != 1 || ev.Rec.Reactions[0].Emojis[0] != "thumbsup" {
		t.Fatalf("record = %+v", ev.Rec)
	}
}

func TestSlackReactionWakeRejectsInvalidEvents(t *testing.T) {
	l := &slackLink{}
	for _, tc := range []struct{ typ, id, payload string }{
		{"reaction_added", "Ev1", `{"user":"U1","reaction":"x","item":{"type":"file","channel":"C1","ts":"1"}}`},
		{"reaction_removed", "Ev1", `{"user":"U1","reaction":"x","item":{"type":"message","channel":"C1","ts":"1"}}`},
		{"reaction_added", "", `{"user":"U1","reaction":"x","item":{"type":"message","channel":"C1","ts":"1"}}`},
		{"reaction_added", "Ev1", `{"reaction":"x","item":{"type":"message","channel":"C1","ts":"1"}}`},
	} {
		if _, ok := l.slackEvent(slackws.Event{Type: tc.typ, EventID: tc.id, Payload: json.RawMessage(tc.payload)}); ok {
			t.Errorf("accepted %+v", tc)
		}
	}
}
