package cli

import (
	"context"
	"fmt"
	"io"
	"sort"
	"strings"

	"github.com/sdougbrown/cli-contract"
	"github.com/sdougbrown/whinny/internal/transport"
)

// maxEmojiList caps the emoji catalog rows the --list text output
// prints; the JSON output is untruncated.
const maxEmojiList = 200

// ReactionsHandler runs `whinny reactions`: with --list it reports the
// transport's reaction support (capabilities and the custom emoji
// catalog); otherwise it sets the caller's complete emoji set on one
// message — an empty argument list clears. The send-path guard chain
// runs before the connection is opened. The server names what the
// caller got wrong (an unknown message_id, an unknown custom emoji),
// so its invalid_params refusals surface as usage errors.
func (d Deps) ReactionsHandler(ctx context.Context, inv clicontract.Invocation, _ io.Writer) (any, error) {
	if inv.Bools["list"] {
		return d.reactionsList(ctx, inv)
	}
	messageID := inv.Flags["message"]
	if messageID == "" {
		return nil, UsageErrorf("reactions: missing --message <message_id>")
	}
	emojis := inv.Args
	// The guard chain runs before connecting, exactly as post: a denial
	// is a non-zero exit carrying the typed denial text, and a refused
	// rate-limit is a bad send outcome that counts toward the breaker.
	st, owned, err := d.storeOwned()
	if err != nil {
		return nil, err
	}
	if owned {
		defer st.Close()
	}
	var room transport.Room
	err = d.send(ctx, st, func() (error, bool) {
		client, owned, err := d.connect(ctx, inv)
		if err != nil {
			if usage := transportUsageError(err, ""); usage != nil {
				return usage, true
			}
			return err, false
		}
		if owned {
			defer client.Close()
		}
		rooms, err := client.RoomList(ctx, transport.RoomListParams{})
		if err != nil {
			return OperationalErrorf("room list: %v", err), false
		}
		room, err = ResolveRoom(rooms.Joined, rooms.NotJoined, inv.Flags["room"])
		if err != nil {
			// A room-resolution failure is a caller mistake, not a bad
			// send outcome: refund without counting toward the breaker.
			return err, true
		}
		reactor, ok := client.(transport.Reactions)
		if !ok || !supportsReactions(client) {
			// A server without the capability would refuse every request
			// server-side, and each refusal would count toward the shared
			// breaker, blocking posts too. Refuse here as a usage error.
			return UsageErrorf("reactions: this server does not offer the reactions capability (see `whinny reactions --list`)"), true
		}
		if err := reactor.SetReactions(ctx, messageID, emojis); err != nil {
			// A caller mistake is a usage error that refunds without
			// counting toward the breaker: a transport refusal (slack), or
			// the server's invalid_params — the react request names what
			// the caller got wrong, such as `Unknown message "m9"` for an
			// id from another room (§4.7 resolves through the caller's
			// visible messages).
			if usage := transportUsageError(err, "reactions: "); usage != nil {
				return usage, true
			}
			return OperationalErrorf("reactions: %v", err), false
		}
		return nil, false
	})
	if err != nil {
		return nil, err
	}

	if inv.Bools["json"] {
		return map[string]any{"message_id": messageID, "room_id": room.ID, "cleared": len(emojis) == 0}, nil
	}
	if len(emojis) == 0 {
		return fmt.Sprintf("cleared reactions on %s", messageID), nil
	}
	return fmt.Sprintf("set reactions on %s: %s", messageID, strings.Join(emojis, " ")), nil
}

// reactionsList reports what the connected transport offers for
// reactions: whether the server advertises the reactions capability,
// and the custom emoji catalog. It is read-only and runs no guard.
func (d Deps) reactionsList(ctx context.Context, inv clicontract.Invocation) (any, error) {
	client, owned, err := d.connect(ctx, inv)
	if err != nil {
		return nil, err
	}
	if owned {
		defer client.Close()
	}
	reactions := supportsReactions(client)
	var emoji map[string]transport.EmojiEntry
	if catalog, ok := client.(interface {
		EmojiCatalog(context.Context) (map[string]transport.EmojiEntry, error)
	}); ok {
		emoji, err = catalog.EmojiCatalog(ctx)
		if err != nil {
			return nil, OperationalErrorf("emoji catalog: %v", err)
		}
	}
	if inv.Bools["json"] {
		return map[string]any{"reactions": reactions, "emoji": emoji}, nil
	}
	var b strings.Builder
	if reactions {
		b.WriteString("reactions: supported (apron §4.7; the request sets the complete emoji set, an empty set clears)\n")
	} else {
		b.WriteString("reactions: not supported on this transport\n")
	}
	if len(emoji) == 0 {
		b.WriteString("custom emoji: none")
	} else {
		names := make([]string, 0, len(emoji))
		for name := range emoji {
			names = append(names, name)
		}
		sort.Strings(names)
		if len(names) > maxEmojiList {
			names = append(names[:maxEmojiList], fmt.Sprintf("… (%d more)", len(names)-maxEmojiList))
		}
		b.WriteString(fmt.Sprintf("custom emoji: %s", strings.Join(names, " ")))
	}
	return strings.TrimSuffix(b.String(), "\n"), nil
}

func supportsReactions(client RoomClient) bool {
	if _, ok := client.(transport.Reactions); !ok {
		return false
	}
	if caps, ok := client.(interface{ HasCapability(string) bool }); ok {
		return caps.HasCapability("reactions")
	}
	return true
}
