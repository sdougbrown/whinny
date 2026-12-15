package cli

import (
	"context"
	"fmt"
	"io"
	"strings"

	"github.com/sdougbrown/cli-contract"
	"github.com/sdougbrown/whinny/internal/transport"
)

// DefaultHistoryLimit is the history limit when --limit is omitted or
// non-positive.
const DefaultHistoryLimit = 50

// historyMessage is one history message's JSON projection.
type historyMessage struct {
	MessageID      string                  `json:"message_id"`
	LogID          int64                   `json:"log_id"`
	RoomID         string                  `json:"room_id"`
	From           transport.From          `json:"from"`
	Text           string                  `json:"text"`
	ReplyTo        string                  `json:"reply_to,omitempty"`
	ReplyCount     int                     `json:"reply_count,omitempty"`
	LatestReply    string                  `json:"latest_reply,omitempty"`
	OmittedReplies int                     `json:"omitted_replies,omitempty"`
	NextBefore     string                  `json:"next_before,omitempty"`
	Deleted        bool                    `json:"deleted,omitempty"`
	Reactions      []transport.ReactionSet `json:"reactions,omitempty"`
}

// HistoryHandler runs `whinny history`: it resolves the room, fetches
// the room's history, and applies the --since/--before cursor filters
// client-side.
func HistoryHandler(d Deps) clicontract.HandleFunc {
	return func(ctx context.Context, inv clicontract.Invocation, _ io.Writer) (any, error) {
		client, owned, err := d.connect(ctx, inv)
		if err != nil {
			return nil, err
		}
		if owned {
			defer client.Close()
		}
		room, err := historyRoom(ctx, client, inv.Flags["room"])
		if err != nil {
			return nil, err
		}
		limit := inv.Ints["limit"]
		if limit <= 0 {
			limit = DefaultHistoryLimit
		}
		params := transport.HistoryParams{RoomID: room.ID, Limit: limit}
		var h transport.HistoryResult
		thread := inv.Flags["thread"]
		if thread != "" {
			reader, ok := client.(transport.ThreadReader)
			if !ok {
				return nil, UsageErrorf("history: --thread is not supported by this transport")
			}
			// Slack pages oldest first. Apply the limit after both cursors.
			params.Limit = 0
			h, err = reader.ThreadHistory(ctx, params, thread)
		} else {
			h, err = client.History(ctx, params)
		}
		if err != nil {
			return nil, OperationalErrorf("history: %v", err)
		}
		msgs := h.Messages
		if before := inv.Flags["before"]; before != "" {
			msgs, err = filterByCursor(msgs, h.Messages, before, false, thread != "")
			if err != nil {
				return nil, err
			}
		}
		if since := inv.Flags["since"]; since != "" {
			msgs, err = filterByCursor(msgs, h.Messages, since, true, thread != "")
			if err != nil {
				return nil, err
			}
		}
		omitted, nextBefore := 0, ""
		if thread != "" && len(msgs) > limit {
			omitted = len(msgs) - limit
			root := 0
			if msgs[0].ReplyTo == nil && msgs[0].MessageID == h.Messages[0].MessageID {
				root = 1
			}
			msgs = append(msgs[:root], msgs[root+omitted:]...)
			if len(msgs) > root {
				nextBefore = msgs[root].MessageID
			}
		}
		reactions := foldReactions(msgs, h.Reactions)
		if inv.Bools["json"] {
			out := make([]historyMessage, 0, len(msgs))
			for _, m := range msgs {
				out = append(out, projectMessage(m, reactions[m.MessageID]))
			}
			if omitted > 0 {
				out[0].OmittedReplies = omitted
				out[0].NextBefore = nextBefore
			}
			return out, nil
		}
		var b strings.Builder
		for i, m := range msgs {
			if omitted > 0 && (m.MessageID == nextBefore || (i == 0 && nextBefore == "")) {
				fmt.Fprintf(&b, "Earlier replies omitted: %d", omitted)
				if nextBefore != "" {
					fmt.Fprintf(&b, " (use --before %s)", nextBefore)
				} else {
					b.WriteString(" (increase --limit)")
				}
				b.WriteByte('\n')
			}
			from := m.From.Name
			if from == "" {
				from = m.From.UserID
			}
			text := ""
			if m.Body != nil {
				text = m.Body.Text
			}
			fmt.Fprintf(&b, "%s: %s\n", from, text)
			if m.ReplyCount > 0 {
				fmt.Fprintf(&b, "  thread_id=%s reply_count=%d\n", m.MessageID, m.ReplyCount)
			}
			for _, set := range reactions[m.MessageID] {
				who := set.From.Name
				if who == "" {
					who = set.From.UserID
				}
				fmt.Fprintf(&b, "  %s reacted %s\n", who, strings.Join(set.Emojis, " "))
			}
		}
		return strings.TrimSuffix(b.String(), "\n"), nil
	}
}

func historyRoom(ctx context.Context, client RoomClient, query string) (transport.Room, error) {
	if threads, ok := client.(transport.ThreadRooms); ok {
		room, found, err := threads.RoomByID(ctx, query)
		if err != nil {
			return transport.Room{}, OperationalErrorf("room lookup: %v", err)
		}
		if found {
			return room, nil
		}
	}
	rooms, err := client.RoomList(ctx, transport.RoomListParams{})
	if err != nil {
		return transport.Room{}, OperationalErrorf("room list: %v", err)
	}
	return ResolveRoom(rooms.Joined, rooms.NotJoined, query)
}

// filterByCursor keeps the messages strictly on one side of the cursor
// message's log id: newer when the since flag is set, older when the
// before flag is set. Resolve both cursors against the unfiltered history.
func filterByCursor(msgs, history []transport.Message, cursorID string, newer, thread bool) ([]transport.Message, error) {
	var cursorLog int64
	found := false
	for _, m := range history {
		if m.MessageID == cursorID {
			cursorLog = int64(m.LogID)
			found = true
			break
		}
	}
	if !found {
		if thread {
			return nil, UsageErrorf("cursor %s not in thread", cursorID)
		}
		return nil, UsageErrorf("cursor %s not in fetched history; increase --limit", cursorID)
	}
	out := make([]transport.Message, 0, len(msgs))
	for _, m := range msgs {
		if (newer && int64(m.LogID) > cursorLog) || (!newer && int64(m.LogID) < cursorLog) {
			out = append(out, m)
		}
	}
	return out, nil
}

func projectMessage(m transport.Message, reactions []transport.ReactionSet) historyMessage {
	out := historyMessage{
		MessageID:   m.MessageID,
		LogID:       int64(m.LogID),
		RoomID:      m.RoomID,
		From:        m.From,
		Deleted:     m.Deleted,
		ReplyCount:  m.ReplyCount,
		LatestReply: m.LatestReply,
	}
	if m.Body != nil {
		out.Text = m.Body.Text
	}
	if m.ReplyTo != nil {
		out.ReplyTo = m.ReplyTo.MessageID
	}
	out.Reactions = reactions
	return out
}

// foldReactions folds a history window's reaction records onto the
// message ids they react to. Each record carries one author's complete
// set at that log position — an empty set is that author's clear — so
// the last record naming an author wins; the fold's result is the
// current sets per message. A record whose message is not in the
// window is dropped.
func foldReactions(msgs []transport.Message, records []transport.ReactionsRecord) map[string][]transport.ReactionSet {
	inWindow := make(map[string]bool, len(msgs))
	for _, m := range msgs {
		inWindow[m.MessageID] = true
	}
	// The current state is one entry per author: the last record that
	// names an author carries their whole set, so it simply overwrites.
	current := make(map[string]map[string]transport.ReactionSet) // messageID -> userID -> set
	// order keeps each message's first-appearance author order, so the
	// projection is deterministic regardless of map iteration.
	order := make(map[string][]string)
	for _, rec := range records {
		if !inWindow[rec.MessageID] {
			continue
		}
		if current[rec.MessageID] == nil {
			current[rec.MessageID] = make(map[string]transport.ReactionSet)
		}
		for _, set := range rec.Reactions {
			userID := set.From.UserID
			if len(set.Emojis) == 0 {
				// The clear drops the author's state and their order
				// entry, so a later re-add appends fresh and cannot
				// leave a stale name in the projection.
				delete(current[rec.MessageID], userID)
				for i, id := range order[rec.MessageID] {
					if id == userID {
						order[rec.MessageID] = append(order[rec.MessageID][:i], order[rec.MessageID][i+1:]...)
						break
					}
				}
				continue
			}
			if _, seen := current[rec.MessageID][userID]; !seen {
				order[rec.MessageID] = append(order[rec.MessageID], userID)
			}
			current[rec.MessageID][userID] = set
		}
	}
	out := make(map[string][]transport.ReactionSet)
	for messageID, authors := range current {
		sets := make([]transport.ReactionSet, 0, len(authors))
		for _, userID := range order[messageID] {
			if set, ok := authors[userID]; ok {
				sets = append(sets, set)
			}
		}
		if len(sets) > 0 {
			out[messageID] = sets
		}
	}
	return out
}
