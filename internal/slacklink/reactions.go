package slacklink

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode"

	"github.com/sdougbrown/whinny/internal/slack"
	"github.com/sdougbrown/whinny/internal/transport"
)

func (c *SlackClient) SetRoomReactions(ctx context.Context, roomID, messageID string, emojis []string) error {
	wanted := make(map[string]bool, len(emojis))
	var names []string
	for _, emoji := range emojis {
		name := emoji
		if len(name) > 1 && name[0] == ':' && name[len(name)-1] == ':' {
			name = name[1 : len(name)-1]
		}
		if name == "" || strings.ContainsFunc(name, func(r rune) bool { return r > unicode.MaxASCII || unicode.IsSpace(r) || unicode.IsControl(r) }) {
			return &transport.InputError{Message: fmt.Sprintf("Slack expects an emoji name such as :thumbsup:, not %q", emoji)}
		}
		if !wanted[name] {
			wanted[name] = true
			names = append(names, name)
		}
	}
	if err := c.resolveSelf(ctx); err != nil {
		return err
	}
	c.selfMu.Lock()
	self := c.selfUserID
	c.selfMu.Unlock()
	if self == "" {
		return fmt.Errorf("slack auth.test returned no user_id")
	}
	reactions, err := c.api.MessageReactions(ctx, roomID, messageID)
	if err != nil {
		return reactionError(err)
	}
	current := make(map[string]bool)
	for _, reaction := range reactions {
		if slices.Contains(reaction.Users, self) {
			current[reaction.Name] = true
		}
	}
	changed := false
	for _, name := range names {
		if !current[name] {
			err := c.api.AddReaction(ctx, roomID, messageID, name)
			if err == nil {
				changed = true
			} else if !slackErrorIs(err, "already_reacted") {
				return reactionWriteError(err, changed)
			}
		}
	}
	for _, reaction := range reactions {
		if current[reaction.Name] && !wanted[reaction.Name] {
			err := c.api.RemoveReaction(ctx, roomID, messageID, reaction.Name)
			if err == nil {
				changed = true
			} else if !slackErrorIs(err, "no_reaction") {
				return reactionWriteError(err, changed)
			}
		}
	}
	return nil
}

func slackErrorIs(err error, codes ...string) bool {
	var api *slack.APIError
	return errors.As(err, &api) && slices.Contains(codes, api.SlackError)
}

func reactionError(err error) error {
	if slackErrorIs(err, "invalid_name", "message_not_found", "channel_not_found", "bad_timestamp") {
		return &transport.InputError{Message: err.Error()}
	}
	return err
}

func reactionWriteError(err error, changed bool) error {
	if changed {
		return fmt.Errorf("some reactions changed before Slack returned an error: %w", err)
	}
	return reactionError(err)
}

func (c *SlackClient) EmojiCatalogKey(ctx context.Context) (string, error) {
	if err := c.resolveSelf(ctx); err != nil {
		return "", err
	}
	c.selfMu.Lock()
	defer c.selfMu.Unlock()
	if c.teamID == "" {
		return "", fmt.Errorf("slack auth.test returned no team_id")
	}
	return "slack:" + c.teamID, nil
}

func (c *SlackClient) EmojiCatalog(ctx context.Context) (map[string]transport.EmojiEntry, error) {
	names, err := c.api.EmojiList(ctx)
	if err != nil {
		return nil, err
	}
	entries := make(map[string]transport.EmojiEntry, len(names)+8)
	for _, name := range []string{"thumbsup", "thumbsdown", "eyes", "tada", "heart", "white_check_mark", "warning", "wave"} {
		entries[name] = transport.EmojiEntry{}
	}
	for name := range names {
		entries[name] = transport.EmojiEntry{}
	}
	return entries, nil
}
