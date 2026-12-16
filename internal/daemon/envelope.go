package daemon

import (
	"fmt"
	"strings"

	"github.com/sdougbrown/whinny/internal/transport"
	"github.com/sdougbrown/whinny/internal/watch"
	"github.com/sdougbrown/whinny/wake"
)

// Envelope is one wake delivery. Text is the envelope document the
// deliverer hands to the target (header line plus message text). From is
// the triggering message's author (the feed backend's "from" field).
// ImageURL is the first image embed URL on the triggering message, ""
// when the message carries none; only the feed backend fetches it.
type Envelope struct {
	Text     string
	From     string
	ImageURL string
	Data     map[string]any `json:"data,omitempty"`
}

type envelopeHeader struct {
	text strings.Builder
	data map[string]any
}

func newEnvelopeHeader(kind string) *envelopeHeader {
	h := &envelopeHeader{data: map[string]any{"kind": kind}}
	h.text.WriteString("[wake kind=")
	h.text.WriteString(kind)
	return h
}

func (h *envelopeHeader) field(key, value string) {
	h.data[key] = value
	switch key {
	case "watch_id":
		key = "id"
	case "watch_note":
		key = "note"
	}
	h.text.WriteByte(' ')
	h.text.WriteString(key)
	h.text.WriteByte('=')
	h.text.WriteString(quoteHeader(value))
}

func (h *envelopeHeader) envelope(text, from string) Envelope {
	h.text.WriteString("]\n")
	h.text.WriteString(text)
	return Envelope{Text: h.text.String(), From: from, Data: h.data}
}

// BuildEnvelope builds the wake envelope for a fired decision, per the design
// doc's daemon↔harness contract:
//
//	[wake kind=mention room=<room_id> from=<user_id> message_id=<id>]
//	<message text>
//
// A watch wake carries the primary hit's id and note on the header line;
// watch-expired envelopes are built by ExpiryEnvelope instead.
func BuildEnvelope(d wake.Decision, msg wake.Msg) Envelope {
	h := newEnvelopeHeader(string(d.Kind))
	if len(d.Watches) > 0 {
		hit := d.Watches[0]
		h.field("watch_id", hit.ID)
		h.field("watch_note", hit.Note)
	}
	h.field("room", msg.RoomID)
	h.field("from", msg.From.UserID)
	h.field("message_id", msg.MessageID)
	if msg.ThreadID != "" {
		h.field("thread_id", msg.ThreadID)
	}
	return h.envelope(msg.Text, msg.From.UserID)
}

// ReactionEnvelope builds the wake envelope for a reaction-set push on
// a message: the header is the standard wake line with kind=reaction
// and the reacting author, and the body is the reaction set's emoji —
// one author per line when several sets arrived.
func ReactionEnvelope(rec transport.ReactionsRecord) Envelope {
	from := rec.Reactions[0].From.UserID
	h := newEnvelopeHeader("reaction")
	h.field("room", rec.RoomID)
	h.field("from", from)
	h.field("message_id", rec.MessageID)
	reactions := make([]map[string]any, 0, len(rec.Reactions))
	var b strings.Builder
	for i, set := range rec.Reactions {
		from := set.From.UserID
		emojis := append([]string{}, set.Emojis...)
		reactions = append(reactions, map[string]any{"from": from, "emojis": emojis})
		if i > 0 {
			b.WriteByte('\n')
		}
		b.WriteString(strings.Join(emojis, " "))
		if from != "" {
			b.WriteString(" from ")
			b.WriteString(from)
		}
	}
	h.data["reactions"] = reactions
	return h.envelope(b.String(), from)
}

func (c Config) senderEnvelope(env Envelope, from wake.From, fromBot bool, supplied ...string) Envelope {
	peer := c.Peers[from.UserID]
	name := from.Name
	if name == "" {
		name = peer.Name
	}
	trust := transport.TrustOther
	if len(supplied) > 0 && supplied[0] != "" {
		trust = supplied[0]
	} else if fromBot || peer.IsBot {
		trust = transport.TrustBot
	} else if from.UserID != "" && c.Owner != "" && from.UserID == c.Owner {
		trust = transport.TrustOwner
	}
	i := strings.IndexByte(env.Text, '\n')
	if i > 0 && env.Text[i-1] == ']' {
		h := envelopeHeader{data: env.Data}
		if name != "" {
			h.field("name", name)
		}
		h.field("trust", trust)
		env.Text = env.Text[:i-1] + h.text.String() + env.Text[i-1:]
	}
	return env
}

func (c Config) reactionEnvelope(rec transport.ReactionsRecord, supplied ...string) Envelope {
	first := rec.Reactions[0].From
	for _, set := range rec.Reactions[1:] {
		if set.From.UserID != first.UserID {
			c.Owner = ""
			supplied = nil
			break
		}
	}
	return c.senderEnvelope(ReactionEnvelope(rec), wake.From{UserID: first.UserID, Name: first.Name}, false, supplied...)
}

// ExpiryEnvelope builds the wake envelope for a watch that expired
// without matching: the header carries the expired watch's id and note,
// and the text is fixed.
func ExpiryEnvelope(w watch.Watch) Envelope {
	h := newEnvelopeHeader("watch-expired")
	h.field("watch_id", w.ID)
	h.field("watch_note", w.Note)
	return h.envelope("no match within ttl", w.Owner)
}

// quoteHeader renders one header value. Values made only of header-safe
// characters go out bare; anything else (spaces, quotes, empties) is
// double-quoted with escapes, so a note like `umpire posted "v2"` stays
// one parseable field. Control characters are escaped (\n, \r, \t, and
// any other byte < 0x20 or 0x7f as \xHH) so a note with a newline can
// never split the single-line wake header.
func quoteHeader(s string) string {
	if s != "" && strings.IndexFunc(s, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' ||
			r == '_' || r == '-' || r == '.' || r == '@' || r == ':' || r == '/')
	}) < 0 {
		return s
	}
	var b strings.Builder
	b.WriteByte('"')
	for _, r := range s {
		switch r {
		case '"':
			b.WriteString(`\"`)
		case '\\':
			b.WriteString(`\\`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			if r < 0x20 || r == 0x7f {
				b.WriteString(fmt.Sprintf(`\x%02x`, r))
			} else {
				b.WriteRune(r)
			}
		}
	}
	b.WriteByte('"')
	return b.String()
}
