package apronws

import (
	"encoding/json"
	"time"

	"github.com/sdougbrown/whinny/internal/transport"
)

type LogID = transport.LogID

// Kind discriminates the payload carried by a Record.
type Kind int

const (
	// KindMessage is an inbound chat message, or its delete tombstone.
	KindMessage Kind = iota
	// KindRoomUpdate is a room membership or metadata change.
	KindRoomUpdate
	// KindReactions is a message's reaction sets push.
	KindReactions
	// KindActivity is an activity push with an open-ended payload.
	KindActivity
)

// Record is a decoded inbound push. Exactly one of the payload fields is
// non-nil, matching Kind.
type Record struct {
	Kind       Kind
	Message    *Message
	RoomUpdate *RoomUpdate
	Reactions  *ReactionsRecord
	Activity   *Activity
}

// ServerInfo is the server push sent on connect.
type ServerInfo struct {
	Apron        int      `json:"apron"`
	Agent        string   `json:"agent"`
	Capabilities []string `json:"capabilities"`
	// Ping is the keepalive interval the server suggests, in seconds.
	// Zero when absent; the client then falls back to 30s.
	Ping time.Duration
	// Ext is the server frame's ext object, raw; nil when absent. Its
	// sections (emoji, command_list, ...) are extension-offered.
	Ext json.RawMessage `json:"ext,omitempty"`
}

func decodeServerInfo(data []byte) (ServerInfo, error) {
	var raw struct {
		Apron        int             `json:"apron"`
		Agent        string          `json:"agent"`
		Capabilities []string        `json:"capabilities"`
		Ping         float64         `json:"ping"`
		Ext          json.RawMessage `json:"ext"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return ServerInfo{}, err
	}
	info := ServerInfo{
		Apron:        raw.Apron,
		Agent:        raw.Agent,
		Capabilities: raw.Capabilities,
		Ext:          raw.Ext,
	}
	if raw.Ping > 0 {
		info.Ping = time.Duration(raw.Ping * float64(time.Second))
	}
	return info, nil
}

type Message = transport.Message
type From = transport.From
type Body = transport.Body
type ReplyTo = transport.ReplyTo

// RoomUpdate is a room_update push. Kind is one of "joined", "left",
// "updated", "memberships"; Raw carries the full payload.
type RoomUpdate struct {
	Kind string
	Raw  json.RawMessage
}

// Activity is an activity push; the payload is open-ended.
type Activity struct {
	Raw json.RawMessage
}

// ReactionsRecord is one reactions record (§4.7): the server logs one
// record per changing author, carrying that author's complete set — an
// empty set is their clear. A message-wide snapshot is several records
// at consecutive log positions.
type ReactionsRecord struct {
	transport.ReactionsRecord
	// Raw carries the full push payload.
	Raw json.RawMessage `json:"-"`
}

// ReactionSet is one author's complete emoji set on a message.
type ReactionSet = transport.ReactionSet

// decodePush decodes an inbound push. Unknown methods return ok=false;
// they are ignored, not errors.
func decodePush(method string, data []byte) (Record, bool) {
	switch method {
	case "message":
		var m Message
		if err := json.Unmarshal(data, &m); err != nil {
			return Record{}, false
		}
		return Record{Kind: KindMessage, Message: &m}, true
	case "room_update":
		var ru RoomUpdate
		if err := json.Unmarshal(data, &ru); err != nil {
			return Record{}, false
		}
		ru.Raw = data
		return Record{Kind: KindRoomUpdate, RoomUpdate: &ru}, true
	case "reactions":
		var r ReactionsRecord
		if err := json.Unmarshal(data, &r); err != nil {
			return Record{}, false
		}
		r.Raw = data
		return Record{Kind: KindReactions, Reactions: &r}, true
	case "activity":
		return Record{Kind: KindActivity, Activity: &Activity{Raw: data}}, true
	default:
		return Record{}, false
	}
}
