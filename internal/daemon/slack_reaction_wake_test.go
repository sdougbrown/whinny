package daemon

import (
	"context"
	"strings"
	"testing"

	"github.com/sdougbrown/whinny/internal/transport"
	"github.com/sdougbrown/whinny/wake"
)

func TestSlackReactionWakeDedupeOwnershipAndMessageCursor(t *testing.T) {
	cfg := baseCfg()
	cfg.Peers = wake.Peers{"peer": {IsBot: true}}
	link, h := startLinkHarness(t, cfg, nil)
	link.push(msgEvent("r1", "u9", "bot", 10))
	link.push(msgEvent("r1", "alice", "other", 11))
	waitCursorAt(t, h.st, "r1", 11)
	reaction := func(id, target, user string) LinkEvent {
		return LinkEvent{Kind: KindReaction, RoomID: "r1", EventID: id, Rec: &transport.ReactionsRecord{RoomID: "r1", MessageID: target, Reactions: []transport.ReactionSet{{From: transport.From{UserID: user}, Emojis: []string{"thumbsup"}}}}}
	}
	link.push(reaction("Ev1", "10", "doug"))
	got := h.dlv.wait(t)
	if !strings.Contains(got.env.Text, "kind=reaction") || !strings.Contains(got.env.Text, "thumbsup from doug") {
		t.Fatalf("wake = %q", got.env.Text)
	}
	if cursor, err := h.st.GetCursor(context.Background(), "r1"); err != nil || cursor != 11 {
		t.Fatalf("cursor after reaction = %d, error %v", cursor, err)
	}
	link.push(reaction("Ev1", "10", "doug"))
	link.push(reaction("Ev2", "11", "doug"))
	link.push(reaction("Ev3", "10", "u9"))
	link.push(reaction("Ev4", "10", "peer"))
	wrongHint := reaction("Ev6", "10", "doug")
	wrongHint.ReactionAuthorID = "alice"
	link.push(wrongHint)
	link.push(msgEvent("r1", "doug", "mention", 12, "u9"))
	got = h.dlv.wait(t)
	if !strings.Contains(got.env.Text, "kind=mention") {
		t.Fatalf("unexpected wake = %q", got.env.Text)
	}
	cursor, err := h.st.GetCursor(context.Background(), "r1")
	if err != nil || cursor != 12 {
		t.Fatalf("cursor = %d, error %v", cursor, err)
	}
	if n := h.dlv.count(); n != 2 {
		t.Fatalf("deliveries = %d, want 2", n)
	}
	link.push(reaction("Ev5", "10", "doug"))
	got = h.dlv.wait(t)
	if !strings.Contains(got.env.Text, "kind=reaction") {
		t.Fatalf("distinct reaction event = %q", got.env.Text)
	}
	threadReply := reaction("Ev7", "unknown-thread-reply", "doug")
	threadReply.ReactionAuthorID = "u9"
	link.push(threadReply)
	got = h.dlv.wait(t)
	if !strings.Contains(got.env.Text, "message_id=unknown-thread-reply") {
		t.Fatalf("thread reaction = %q", got.env.Text)
	}
}
