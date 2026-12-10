package transport

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
)

// LogID is a position in the server's append-only log (§2.1): a decimal
// string of Unix epoch milliseconds on the wire, an int64 in Go. The
// decoder accepts the string shape the protocol names and a bare number.
type LogID int64

func (l *LogID) UnmarshalJSON(data []byte) error {
	s := string(bytes.TrimSpace(data))
	if s == "null" {
		return nil
	}
	// A JSON string keeps its quotes; strip one pair.
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		s = s[1 : len(s)-1]
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return fmt.Errorf("log_id must be a decimal string: %w", err)
	}
	*l = LogID(n)
	return nil
}

// MarshalJSON emits the wire shape: a decimal string.
func (l LogID) MarshalJSON() ([]byte, error) {
	return []byte(strconv.Quote(strconv.FormatInt(int64(l), 10))), nil
}

// Message is an inbound chat message push. A delete tombstone drops Body
// and Ext; at equal LogID a tombstone wins over the message it replaces.
type Message struct {
	MessageID string `json:"message_id"`
	LogID     LogID  `json:"log_id"`
	PrevLogID *LogID `json:"prev_log_id"`
	RoomID    string `json:"room_id"`
	From      From   `json:"from"`
	// Body is nil for a delete tombstone.
	Body *Body `json:"body"`
	// ReplyTo, when present, links the message to the one it replies to.
	ReplyTo *ReplyTo `json:"reply_to"`
	// Deleted is set on a delete tombstone.
	Deleted bool `json:"deleted"`
	// Ext is nil for a delete tombstone.
	Ext json.RawMessage `json:"ext"`
}

// From identifies the author of a message.
type From struct {
	UserID string `json:"user_id"`
	Name   string `json:"name"`
}

// Body is the content of a message.
type Body struct {
	Text     string          `json:"text"`
	Mentions json.RawMessage `json:"mentions,omitempty"`
	Embeds   json.RawMessage `json:"embeds,omitempty"`
}

// ReplyTo links a message or post to the message it replies to.
type ReplyTo struct {
	MessageID string `json:"message_id"`
}

// ReactionsRecord is one reactions record (§4.7): the server logs one
// record per changing author, carrying that author's complete set — an
// empty set is their clear. A message-wide snapshot is several records
// at consecutive log positions.
type ReactionsRecord struct {
	LogID     LogID         `json:"log_id"`
	MessageID string        `json:"message_id"`
	RoomID    string        `json:"room_id"`
	Reactions []ReactionSet `json:"reactions"`
	// Raw carries the full push payload.
	Raw json.RawMessage `json:"-"`
}

// ReactionSet is one author's complete emoji set on a message.
type ReactionSet struct {
	From   From     `json:"from"`
	Emojis []string `json:"emojis"`
}

// EmojiEntry is one custom emoji's catalog entry.
type EmojiEntry struct {
	URL    string `json:"url"`
	Width  int    `json:"width,omitempty"`
	Height int    `json:"height,omitempty"`
	Alt    string `json:"alt,omitempty"`
}

// PostParams is the params for the "message" request. The room is always
// explicit; an absent ReplyTo creates a new message.
type PostParams struct {
	RoomID  string   `json:"room_id"`
	Body    Body     `json:"body"`
	ReplyTo *ReplyTo `json:"reply_to,omitempty"`
}

// PostResult is the "message" request's result. Raw carries the full
// result object.
type PostResult struct {
	MessageID string `json:"message_id"`
	Raw       json.RawMessage
}

// HistoryParams is the params for the "history" request.
type HistoryParams struct {
	RoomID string `json:"room_id,omitempty"`
	Limit  int    `json:"limit,omitempty"`
}

// HistoryResult is the "history" request's result. Raw carries the full
// result object. Reactions holds the log's reaction records (§4.7),
// oldest first. Each record carries one author's complete set at that
// log position; an empty set is that author's clear.
type HistoryResult struct {
	Messages    []Message         `json:"messages"`
	Reactions   []ReactionsRecord `json:"reactions,omitempty"`
	Rooms       json.RawMessage   `json:"rooms,omitempty"`
	LatestLogID LogID             `json:"latest_log_id"`
	Raw         json.RawMessage
}

// RoomListParams is the params for the "room_list" request.
type RoomListParams struct {
	Filter      string          `json:"filter,omitempty"`
	Members     json.RawMessage `json:"members,omitempty"`
	LatestLogID LogID           `json:"latest_log_id,omitempty"`
}

// Room is a room as reported by room_list and room_set. Fields the
// protocol does not name are dropped.
type Room struct {
	ID           string `json:"room_id"`
	Title        string `json:"title,omitempty"`
	ParentRoomID string `json:"parent_room_id,omitempty"`
}

// RoomListResult is the "room_list" request's result. Raw carries the full
// result object.
type RoomListResult struct {
	Joined    []Room `json:"joined"`
	NotJoined []Room `json:"not_joined,omitempty"`
	Raw       json.RawMessage
}

// CreateThreadParams is the params for creating a thread: a room_set with
// no room_id.
type CreateThreadParams struct {
	ParentRoomID string `json:"parent_room_id"`
	Title        string `json:"title,omitempty"`
}
