package transport

import (
	"context"
	"errors"

	"github.com/sdougbrown/whinny/internal/store"
	"github.com/sdougbrown/whinny/wake"
)

// KindMessage is the LinkEvent kind for an inbound chat message. The
// policy treats app mentions and normal messages alike, so both arrive
// as messages.
const KindMessage = "message"

const MaxWatchTTLSeconds = store.MaxTTLSeconds

// ErrInvalidEvent identifies an unordered message missing its event ID.
var ErrInvalidEvent = errors.New("transport: unordered message requires EventID")

// Tail follows a whole room (Room) or a single thread (ThreadID).
type Tail struct {
	RoomID, ThreadID string
	Room             bool
}

// TailObserver replaces the link's entire set of followed conversations.
type TailObserver interface {
	SetTails(ctx context.Context, tails []Tail) error
}

// ThreadPolicy configures automatic watches on the bot's own posts.
type ThreadPolicy interface {
	OwnThreadWatch() (persistent bool, ttlSeconds int, onRoot bool)
}

// KindReaction is the LinkEvent kind for an inbound reaction-set push
// on a message. Msg carries the reacted-to message's id with an empty
// Text; Rec carries the full reaction-set record.
const KindReaction = "reaction"

// Link supplies live events and replay for the wake daemon.
type Link interface {
	// Events delivers inbound message events; other kinds are filtered
	// by the implementation. The channel closes when the transport
	// stops or ctx is done.
	Events(ctx context.Context) (<-chan LinkEvent, error)
	// Replay returns message and reaction events for a room strictly
	// newer than after (a cursor; 0 = from the start), oldest first,
	// capped. Reaction events carry the full record in Rec.
	Replay(ctx context.Context, roomID string, after int64, limit int) ([]LinkEvent, error)
	// Rooms lists the rooms the bot is in.
	Rooms(ctx context.Context) ([]RoomRef, error)
}

const (
	TrustOwner = "owner"
	TrustOther = "other"
	TrustBot   = "bot"
)

// LinkEvent is one inbound event from a Link. Cursor is the transport's
// monotonic position for the message (apron log_id, Slack ts in
// microseconds); the daemon stores it as the room cursor for dedupe
// and catch-up.
type LinkEvent struct {
	Kind   string
	RoomID string
	Msg    wake.Msg
	Cursor int64
	// EventID identifies live events outside the room cursor domain.
	EventID string
	// Wake supplies an authoritative wake kind in resident mode.
	Wake string
	// WatchOnly skips local mention, reply and ambient triggers.
	WatchOnly bool
	// Unordered deduplicates messages by EventID instead of Cursor.
	Unordered bool
	// ReactionAuthorID is the reacted-to message's author, when supplied.
	ReactionAuthorID string
	FromBot          bool
	// Trust is the transport's authoritative sender label: TrustOwner,
	// TrustOther, or TrustBot. Leave it empty for local derivation.
	Trust    string
	LiveEdit bool
	// ImageURL is the first image attachment's URL, "" when none.
	ImageURL string
	// Rec is the full reaction-set record on a KindReaction event.
	Rec *ReactionsRecord
	// Handled, if set, is called exactly once by the daemon for each live
	// or replayed event, including duplicates, filtered and unknown events.
	// Nil means the wake is durable or none was needed; shared mode instead
	// reports completion after all direct dispatch attempts. On error, do
	// not acknowledge upstream; redeliver before advancing the room cursor.
	Handled func(error)
}

// RoomRef is one room the bot is in.
type RoomRef struct{ ID, Title string }
