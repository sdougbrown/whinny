package transport

import (
	"context"
	"github.com/sdougbrown/whinny/wake"
)

// KindMessage is the LinkEvent kind for an inbound chat message. The
// policy treats app mentions and normal messages alike, so both arrive
// as messages.
const KindMessage = "message"

// KindReaction is the LinkEvent kind for an inbound reaction-set push
// on a message. Msg carries the reacted-to message's id with an empty
// Text; Rec carries the full reaction-set record.
const KindReaction = "reaction"

// Link is the room transport the daemon runs over. The daemon is the
// consumer: it needs inbound message events, posting, history (for
// catch-up and reply-author lookups), and the room list; everything
// transport-specific (Slack threads, apron log ids) stays behind the
// implementations.
type Link interface {
	// Events delivers inbound message events; other kinds are filtered
	// by the implementation. The channel closes when the transport
	// stops or ctx is done.
	Events(ctx context.Context) (<-chan LinkEvent, error)
	// Post sends text to a room, optionally as a reply; returns the
	// message id.
	Post(ctx context.Context, roomID, text, replyTo string) (string, error)
	// History returns message and reaction events for a room strictly
	// newer than after (a cursor; 0 = from the start), oldest first,
	// capped. Reaction events carry the full record in Rec.
	History(ctx context.Context, roomID string, after int64, limit int) ([]LinkEvent, error)
	// Rooms lists the rooms the bot is in.
	Rooms(ctx context.Context) ([]RoomRef, error)
}

// LinkEvent is one inbound event from a Link. Cursor is the transport's
// monotonic position for the message (apron log_id, Slack ts in
// microseconds); the daemon stores it as the room cursor for dedupe
// and catch-up.
type LinkEvent struct {
	Kind     string
	RoomID   string
	Msg      wake.Msg
	Cursor   int64
	FromBot  bool
	LiveEdit bool
	// ImageURL is the first image attachment's URL, "" when none.
	ImageURL string
	// Rec is the full reaction-set record on a KindReaction event.
	Rec *ReactionsRecord
}

// RoomRef is one room the bot is in.
type RoomRef struct{ ID, Title string }
