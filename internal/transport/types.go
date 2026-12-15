package transport

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
)

// LogID is a transport-assigned position. CLI history JSON represents it
// as a decimal string.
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

// MarshalJSON renders the CLI history cursor as a decimal string.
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
	ReplyTo     *ReplyTo `json:"reply_to"`
	ReplyCount  int      `json:"reply_count,omitempty"`
	LatestReply string   `json:"latest_reply,omitempty"`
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

// ReactionsRecord reports complete reaction sets at one log position.
type ReactionsRecord struct {
	LogID     LogID         `json:"log_id"`
	MessageID string        `json:"message_id"`
	RoomID    string        `json:"room_id"`
	Reactions []ReactionSet `json:"reactions"`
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

// PostResult identifies the message that was sent.
type PostResult struct {
	MessageID string `json:"message_id"`
}

// HistoryParams is the params for the "history" request.
type HistoryParams struct {
	RoomID string `json:"room_id,omitempty"`
	Limit  int    `json:"limit,omitempty"`
}

// HistoryResult contains messages and reaction sets in ascending log order.
type HistoryResult struct {
	Messages    []Message         `json:"messages"`
	Reactions   []ReactionsRecord `json:"reactions,omitempty"`
	LatestLogID LogID             `json:"latest_log_id"`
}

type RoomListParams struct{}

// Room identifies a chat room and its optional parent.
type Room struct {
	ID           string `json:"room_id"`
	Title        string `json:"title,omitempty"`
	ParentRoomID string `json:"parent_room_id,omitempty"`
}

// RoomListResult separates rooms by membership.
type RoomListResult struct {
	Joined    []Room `json:"joined"`
	NotJoined []Room `json:"not_joined,omitempty"`
}

// CreateThreadParams names the parent room and the new thread's title.
type CreateThreadParams struct {
	ParentRoomID string `json:"parent_room_id"`
	Title        string `json:"title,omitempty"`
}
