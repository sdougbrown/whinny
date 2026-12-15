package slacklink

import (
	"context"
	"log"
	"sort"
	"sync"

	"github.com/sdougbrown/whinny/internal/slack"
	"github.com/sdougbrown/whinny/internal/transport"
)

// SlackClient is the RoomClient over the Slack Web API: the CLI's send
// path for the slack transport. It translates the apron-shaped
// interface to Slack calls: rooms are channels (conversations.list),
// posts are chat.postMessage, history is conversations.history or conversations.replies.
//
// Slack threads are not rooms: CreateThread is a usage error, and
// JoinRoom is a no-op (posting to a channel the bot is in needs no
// join). NotJoined holds the channels the bot is not a member of
// (is_member false), so room resolution by id still reaches them.
type SlackClient struct {
	api *slack.Client
	// selfMu guards the bot identity resolved lazily by History so
	// bot-authored messages attribute the same way the daemon
	// attributes them (shared slack.AuthorID rule).
	selfMu     sync.Mutex
	selfUserID string
	selfBotID  string
}

// NewSlackClient wraps a Slack Web API client as a RoomClient.
func NewSlackClient(api *slack.Client) *SlackClient {
	return &SlackClient{api: api}
}

// PostMessage posts p.Body.Text to the channel p.RoomID, threading it
// under p.ReplyTo.MessageID when set. The result's MessageID is the
// posted message's ts.
func (c *SlackClient) PostMessage(ctx context.Context, p transport.PostParams) (transport.PostResult, error) {
	threadTS := ""
	if p.ReplyTo != nil {
		threadTS = p.ReplyTo.MessageID
	}
	res, err := c.api.PostMessage(ctx, slack.PostParams{
		Channel:  p.RoomID,
		Text:     p.Body.Text,
		ThreadTS: threadTS,
	})
	if err != nil {
		return transport.PostResult{}, err
	}
	return transport.PostResult{MessageID: res.TS}, nil
}

// RoomList lists unarchived channels, IMs, and MPIMs — the same
// listing as the daemon's slackLink.Rooms (same type set, archived
// channels excluded on both), so receive and send agree on which rooms
// exist; it shares the same known limitation: under a bot token
// conversations.list returns no MPIMs. It follows cursors and splits
// the result: joined holds channels the bot is a member of and the
// bot's own IMs, not-joined holds the rest.
func (c *SlackClient) RoomList(ctx context.Context, _ transport.RoomListParams) (transport.RoomListResult, error) {
	// The shared listing keeps receive and send agreeing on which
	// rooms exist. IMs count as joined: the bot is by definition in
	// its own IMs.
	channels, err := c.api.ConversationsListAll(ctx,
		[]string{"public_channel", "private_channel", "mpim", "im"})
	if err != nil {
		return transport.RoomListResult{}, err
	}
	var joined, notJoined []transport.Room
	for _, ch := range channels {
		room := transport.Room{ID: ch.ID, Title: ch.Name}
		if ch.IsMember || ch.IsIM {
			joined = append(joined, room)
		} else {
			notJoined = append(notJoined, room)
		}
	}
	return transport.RoomListResult{Joined: joined, NotJoined: notJoined}, nil
}

// History fetches the channel's message history and maps each Slack
// message to the apron shape: the message id is the ts, the author is
// the user id, and the thread parent is ReplyTo.
func (c *SlackClient) History(ctx context.Context, p transport.HistoryParams) (transport.HistoryResult, error) {
	res, err := c.api.ConversationsHistory(ctx, slack.HistoryParams{
		Channel: p.RoomID,
		Limit:   p.Limit,
	})
	if err != nil {
		return transport.HistoryResult{}, err
	}
	return c.projectHistory(ctx, res.Messages), nil
}

func (c *SlackClient) ThreadHistory(ctx context.Context, p transport.HistoryParams, threadID string) (transport.HistoryResult, error) {
	messages, err := c.api.ConversationsReplies(ctx, p.RoomID, threadID, p.Limit)
	if err != nil {
		return transport.HistoryResult{}, err
	}
	return c.projectHistory(ctx, messages), nil
}

func (c *SlackClient) projectHistory(ctx context.Context, messages []slack.Msg) transport.HistoryResult {
	// Slack returns channel history newest first; the history contract is oldest
	// first, matching the daemon's slackLink ordering.
	sort.Slice(messages, func(i, j int) bool {
		return slack.TSToCursor(messages[i].MessageID) < slack.TSToCursor(messages[j].MessageID)
	})
	if err := c.resolveSelf(ctx); err != nil {
		// Attribution is the only thing the identity drives: a
		// transient auth.test failure must not throw away the
		// already-fetched history. The bot's own posts then
		// attribute as bot:<bot id>.
		log.Printf("whinny: resolve slack identity: %v", err)
	}
	msgs := make([]transport.Message, 0, len(messages))
	for _, m := range messages {
		if m.DeletedTS != "" || m.Subtype == "message_deleted" {
			// A tombstone replaces the message it removes: the id
			// is the deleted message's ts and the body is nil,
			// matching the apron contract.
			id := m.DeletedTS
			if id == "" {
				id = m.MessageID
			}
			msgs = append(msgs, transport.Message{
				LogID:     transport.LogID(slack.TSToCursor(id)),
				MessageID: id,
				RoomID:    m.RoomID,
				Deleted:   true,
			})
			continue
		}
		// The ts converts to a log position so --since/--before
		// filtering works on Slack; per-channel ordering is preserved.
		from := slack.AuthorID(m.FromUserID, m.BotID, c.selfUserID, c.selfBotID)
		msg := transport.Message{
			LogID:       transport.LogID(slack.TSToCursor(m.MessageID)),
			MessageID:   m.MessageID,
			RoomID:      m.RoomID,
			From:        transport.From{UserID: from},
			Body:        &transport.Body{Text: m.Text},
			ReplyCount:  m.ReplyCount,
			LatestReply: m.LatestReply,
		}
		if m.ReplyTo != "" {
			msg.ReplyTo = &transport.ReplyTo{MessageID: m.ReplyTo}
		}
		msgs = append(msgs, msg)
	}
	return transport.HistoryResult{Messages: msgs}
}

// CreateThread is a usage error: Slack threads are not rooms, so the
// --thread-of flow has no Slack equivalent.
func (c *SlackClient) CreateThread(_ context.Context, _ transport.CreateThreadParams) (transport.Room, error) {
	return transport.Room{}, &transport.InputError{Message: "thread rooms are not supported on the Slack transport (Slack threads are not rooms)"}
}

// JoinRoom is a no-op: posting to a Slack channel the bot is in
// requires no join.
func (c *SlackClient) JoinRoom(_ context.Context, _ string) error { return nil }

// Close is a no-op: the Web API client holds no connection.
func (c *SlackClient) Close() {}

// resolveSelf resolves the bot's identity once via auth.test; the
// attribution rule needs it to map the bot's own posts to its user id.
func (c *SlackClient) resolveSelf(ctx context.Context) error {
	c.selfMu.Lock()
	defer c.selfMu.Unlock()
	if c.selfUserID != "" {
		return nil
	}
	res, err := c.api.AuthTest(ctx)
	if err != nil {
		return err
	}
	c.selfUserID, c.selfBotID = res.UserID, res.BotID
	return nil
}
