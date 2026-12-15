// Package slack is the Slack transport for whinny: a Web API client and
// the message-event mapping the daemon consumes. The Socket Mode client
// lives in the slackws subpackage and shares this package's APIError.
package slack

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const defaultBaseURL = "https://slack.com/api"

// Client is a Slack Web API client. It is safe for concurrent use.
type Client struct {
	token   string
	baseURL string
	http    *http.Client
}

// ClientOption configures a Client.
type ClientOption func(*Client)

// WithBaseURL overrides the Web API base URL (tests).
func WithBaseURL(u string) ClientOption {
	return func(c *Client) { c.baseURL = strings.TrimSuffix(u, "/") }
}

// WithHTTPClient overrides the HTTP client (tests).
func WithHTTPClient(h *http.Client) ClientOption {
	return func(c *Client) { c.http = h }
}

// NewClient returns a Web API client authenticated with the bot token.
func NewClient(botToken string, opts ...ClientOption) *Client {
	c := &Client{token: botToken, baseURL: defaultBaseURL, http: http.DefaultClient}
	for _, opt := range opts {
		opt(c)
	}
	return c
}

// PostParams is the params for chat.postMessage.
type PostParams struct {
	Channel  string
	Text     string
	ThreadTS string
}

// PostResult is the chat.postMessage result.
type PostResult struct {
	TS      string
	Channel string
}

// PostMessage posts a message to a channel or thread. An empty ThreadTS
// posts a top-level message.
func (c *Client) PostMessage(ctx context.Context, p PostParams) (PostResult, error) {
	var out struct {
		TS      string `json:"ts"`
		Channel string `json:"channel"`
	}
	params := map[string]string{"channel": p.Channel, "text": p.Text}
	if p.ThreadTS != "" {
		params["thread_ts"] = p.ThreadTS
	}
	err := c.call(ctx, "chat.postMessage", params, &out)
	if err != nil {
		return PostResult{}, err
	}
	return PostResult{TS: out.TS, Channel: out.Channel}, nil
}

// ConversationsListAll lists every unarchived conversation of the
// given types, following response cursors. Both room listings — the
// daemon's reconnect catch-up and the CLI's send-path resolution —
// share it, so the two paths cannot drift apart. As a belt-and-braces
// guard against API non-compliance it also filters channels that
// report is_archived despite exclude_archived.
func (c *Client) ConversationsListAll(ctx context.Context, types []string) ([]Channel, error) {
	var out []Channel
	cursor := ""
	for {
		res, err := c.ConversationsList(ctx, ListParams{
			Types:           types,
			Cursor:          cursor,
			Limit:           200,
			ExcludeArchived: true,
		})
		if err != nil {
			return nil, err
		}
		for _, ch := range res.Channels {
			if ch.IsArchived {
				continue
			}
			out = append(out, ch)
		}
		if res.NextCursor == "" {
			return out, nil
		}
		cursor = res.NextCursor
	}
}

// AuthResult is the auth.test result.
type AuthResult struct {
	UserID string
	BotID  string
}

// AuthTest authenticates the token and returns the caller's identity:
// the bot's user id and bot id.
func (c *Client) AuthTest(ctx context.Context) (AuthResult, error) {
	var out struct {
		UserID string `json:"user_id"`
		BotID  string `json:"bot_id"`
	}
	if err := c.call(ctx, "auth.test", map[string]string{}, &out); err != nil {
		return AuthResult{}, err
	}
	return AuthResult{UserID: out.UserID, BotID: out.BotID}, nil
}

// ConnectionsOpen opens a Socket Mode connection via
// apps.connections.open (app-level token) and returns the WSS URL.
// It rides the same call path as every other Web API method, so
// bearer auth, ok:false, non-200, and 429 semantics are shared.
func (c *Client) ConnectionsOpen(ctx context.Context) (string, error) {
	var out struct {
		URL string `json:"url"`
	}
	if err := c.call(ctx, "apps.connections.open", map[string]string{}, &out); err != nil {
		return "", err
	}
	if out.URL == "" {
		return "", fmt.Errorf("apps.connections.open: empty url")
	}
	return out.URL, nil
}

// ListParams is the params for conversations.list.
type ListParams struct {
	Types  []string
	Cursor string
	Limit  int
	// ExcludeArchived drops archived channels from the result.
	ExcludeArchived bool
}

// Channel is one room from conversations.list.
type Channel struct {
	ID   string
	Name string
	IsIM bool
	// IsMember is the channel object's is_member: the bot is a member.
	IsMember bool
	// IsArchived is the channel object's is_archived.
	IsArchived bool
}

// ListResult is the conversations.list result.
type ListResult struct {
	Channels   []Channel
	NextCursor string
}

// ConversationsList lists channels, private channels, IMs, and MPIMs as
// requested.
func (c *Client) ConversationsList(ctx context.Context, p ListParams) (ListResult, error) {
	params := url.Values{"types": {strings.Join(p.Types, ",")}}
	if p.Cursor != "" {
		params.Set("cursor", p.Cursor)
	}
	if p.Limit > 0 {
		params.Set("limit", strconv.Itoa(p.Limit))
	}
	if p.ExcludeArchived {
		params.Set("exclude_archived", "true")
	}
	var out struct {
		Channels []struct {
			ID         string `json:"id"`
			Name       string `json:"name"`
			IsIM       bool   `json:"is_im"`
			IsChannel  bool   `json:"is_channel"`
			IsGroup    bool   `json:"is_group"`
			IsMember   bool   `json:"is_member"`
			IsArchived bool   `json:"is_archived"`
		} `json:"channels"`
		ResponseMetadata struct {
			NextCursor string `json:"next_cursor"`
		} `json:"response_metadata"`
	}
	if err := c.get(ctx, "conversations.list", params, &out); err != nil {
		return ListResult{}, err
	}
	res := ListResult{NextCursor: out.ResponseMetadata.NextCursor}
	for _, ch := range out.Channels {
		res.Channels = append(res.Channels, Channel{ID: ch.ID, Name: ch.Name, IsIM: ch.IsIM, IsMember: ch.IsMember, IsArchived: ch.IsArchived})
	}
	return res, nil
}

// HistoryParams is the params for conversations.history.
type HistoryParams struct {
	Channel string
	Cursor  string
	Oldest  string
	Limit   int
}

// HistoryResult holds one page of channel or thread history.
type HistoryResult struct {
	Messages   []Msg
	NextCursor string
	HasMore    bool
}

// ConversationsHistory fetches a channel's message history. Messages are
// mapped to the daemon-facing Msg shape; the channel fills Msg.RoomID.
func (c *Client) ConversationsHistory(ctx context.Context, p HistoryParams) (HistoryResult, error) {
	params := map[string]any{"channel": p.Channel}
	if p.Cursor != "" {
		params["cursor"] = p.Cursor
	}
	if p.Oldest != "" {
		params["oldest"] = p.Oldest
	}
	if p.Limit > 0 {
		params["limit"] = p.Limit
	}
	var out historyPage
	if err := c.call(ctx, "conversations.history", params, &out); err != nil {
		return HistoryResult{}, err
	}
	return out.decode("conversations.history", p.Channel)
}

// ConversationsReplies counts the root toward limit. Zero reads every page.
func (c *Client) ConversationsReplies(ctx context.Context, channel, threadTS string, limit int) ([]Msg, error) {
	q := url.Values{"channel": {channel}, "ts": {threadTS}}
	var messages []Msg
	seenCursors := make(map[string]bool)
	seenMessages := make(map[string]bool)
	for limit == 0 || len(messages) < limit {
		pageSize := 200
		if limit > 0 {
			pageSize = min(pageSize, limit-len(messages))
		}
		q.Set("limit", strconv.Itoa(pageSize))
		var out historyPage
		if err := c.get(ctx, "conversations.replies", q, &out); err != nil {
			return nil, err
		}
		page, err := out.decode("conversations.replies", channel)
		if err != nil {
			return nil, err
		}
		for _, msg := range page.Messages {
			if seenMessages[msg.MessageID] {
				continue
			}
			seenMessages[msg.MessageID] = true
			messages = append(messages, msg)
			if len(messages) == limit {
				return messages, nil
			}
		}
		if page.NextCursor == "" {
			if page.HasMore {
				return nil, fmt.Errorf("conversations.replies: missing pagination cursor")
			}
			break
		}
		if seenCursors[page.NextCursor] {
			return nil, fmt.Errorf("conversations.replies: repeated pagination cursor")
		}
		seenCursors[page.NextCursor] = true
		q.Set("cursor", page.NextCursor)
	}
	return messages, nil
}

type historyPage struct {
	Messages         []json.RawMessage `json:"messages"`
	HasMore          bool              `json:"has_more"`
	ResponseMetadata struct {
		NextCursor string `json:"next_cursor"`
	} `json:"response_metadata"`
}

func (out historyPage) decode(method, channel string) (HistoryResult, error) {
	res := HistoryResult{NextCursor: out.ResponseMetadata.NextCursor, HasMore: out.HasMore}
	for _, raw := range out.Messages {
		m, err := DecodeMessage(raw)
		if err != nil {
			return HistoryResult{}, fmt.Errorf("%s: %w", method, err)
		}
		m.RoomID = channel
		res.Messages = append(res.Messages, m)
	}
	return res, nil
}

// ConversationsOpen opens (or finds) the IM channel with a user and
// returns its channel id.
func (c *Client) ConversationsOpen(ctx context.Context, userID string) (string, error) {
	var out struct {
		Channel struct {
			ID string `json:"id"`
		} `json:"channel"`
	}
	params := map[string]string{"users": userID}
	if err := c.call(ctx, "conversations.open", params, &out); err != nil {
		return "", err
	}
	return out.Channel.ID, nil
}

// User is one user from users.list.
type User struct {
	ID      string
	Name    string
	IsBot   bool
	Deleted bool
}

// UsersList lists all users, following cursors.
func (c *Client) UsersList(ctx context.Context) ([]User, error) {
	var users []User
	cursor := ""
	for {
		params := map[string]any{"limit": 200}
		if cursor != "" {
			params["cursor"] = cursor
		}
		var out struct {
			Members []struct {
				ID      string `json:"id"`
				Name    string `json:"name"`
				IsBot   bool   `json:"is_bot"`
				Deleted bool   `json:"deleted"`
			} `json:"members"`
			ResponseMetadata struct {
				NextCursor string `json:"next_cursor"`
			} `json:"response_metadata"`
		}
		if err := c.call(ctx, "users.list", params, &out); err != nil {
			return nil, err
		}
		for _, u := range out.Members {
			users = append(users, User{ID: u.ID, Name: u.Name, IsBot: u.IsBot, Deleted: u.Deleted})
		}
		if out.ResponseMetadata.NextCursor == "" {
			return users, nil
		}
		cursor = out.ResponseMetadata.NextCursor
	}
}

// call performs one Web API call: POST <base>/<method> with a JSON body,
// then decodes Slack's response envelope. Slack signals failures three
// ways: an ok:false envelope on 200, HTTP 429 with Retry-After, and other
// non-200 statuses; all become APIError.
func (c *Client) call(ctx context.Context, method string, params any, out any) error {
	body, err := json.Marshal(params)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/"+method, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	return c.do(req, method, out)
}

func (c *Client) get(ctx context.Context, method string, query url.Values, out any) error {
	endpoint := c.baseURL + "/" + method
	if len(query) > 0 {
		endpoint += "?" + query.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return err
	}
	return c.do(req, method, out)
}

func (c *Client) do(req *http.Request, method string, out any) error {
	req.Header.Set("Authorization", "Bearer "+c.token)
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusTooManyRequests {
		apiErr := &APIError{Method: method, SlackError: "rate_limited", RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After"))}
		return apiErr
	}
	if resp.StatusCode != http.StatusOK {
		return &APIError{Method: method, SlackError: fmt.Sprintf("http_%d", resp.StatusCode)}
	}
	maxBytes := int64(1 << 20)
	if method == "emoji.list" {
		maxBytes = 16 << 20
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	if err != nil {
		return err
	}
	if int64(len(data)) > maxBytes {
		return fmt.Errorf("slack %s: response exceeds %d bytes", method, maxBytes)
	}
	var envelope struct {
		OK    bool            `json:"ok"`
		Error string          `json:"error"`
		Raw   json.RawMessage `json:"-"`
	}
	if err := json.Unmarshal(data, &envelope); err != nil {
		return fmt.Errorf("slack %s: decode response: %w", method, err)
	}
	if !envelope.OK {
		return &APIError{Method: method, SlackError: envelope.Error}
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(data, out)
}

// parseRetryAfter parses a Retry-After header in seconds; absent or
// unparseable values are 0.
func parseRetryAfter(h string) time.Duration {
	secs, err := strconv.Atoi(strings.TrimSpace(h))
	if err != nil || secs < 0 {
		return 0
	}
	return time.Duration(secs) * time.Second
}
