package slack

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/url"
)

type Reaction struct {
	Name  string   `json:"name"`
	Users []string `json:"users"`
}

func (c *Client) MessageReactions(ctx context.Context, channel, ts string) ([]Reaction, error) {
	var out struct {
		Message *struct {
			Reactions []Reaction `json:"reactions"`
		} `json:"message"`
	}
	if err := c.get(ctx, "reactions.get", url.Values{"channel": {channel}, "timestamp": {ts}}, &out); err != nil {
		return nil, err
	}
	if out.Message == nil {
		return nil, fmt.Errorf("slack reactions.get: missing message")
	}
	return out.Message.Reactions, nil
}

func (c *Client) AddReaction(ctx context.Context, channel, ts, name string) error {
	return c.call(ctx, "reactions.add", map[string]string{"channel": channel, "timestamp": ts, "name": name}, nil)
}

func (c *Client) RemoveReaction(ctx context.Context, channel, ts, name string) error {
	return c.call(ctx, "reactions.remove", map[string]string{"channel": channel, "timestamp": ts, "name": name}, nil)
}

func (c *Client) EmojiCatalogKey() string {
	digest := sha256.Sum256([]byte(c.baseURL + "\x00" + c.token))
	return fmt.Sprintf("slack:%x", digest)
}

func (c *Client) EmojiList(ctx context.Context) (map[string]string, error) {
	var out struct {
		Emoji map[string]string `json:"emoji"`
	}
	err := c.get(ctx, "emoji.list", nil, &out)
	return out.Emoji, err
}
