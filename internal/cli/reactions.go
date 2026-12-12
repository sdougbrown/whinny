package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"sort"
	"strings"
	"time"

	"github.com/sdougbrown/cli-contract"
	"github.com/sdougbrown/whinny/internal/transport"
)

// maxEmojiList caps the emoji catalog rows the --list text output
// prints; the JSON output is untruncated.
const maxEmojiList = 200
const maxEmojiMatches = 20
const emojiCatalogTTL = 24 * time.Hour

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
	if inv.Flags["find"] != "" {
		return nil, UsageErrorf("reactions: --find requires --list")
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
		if !supportsReactions(client) {
			// A server without the capability would refuse every request
			// server-side, and each refusal would count toward the shared
			// breaker, blocking posts too. Refuse here as a usage error.
			return UsageErrorf("reactions: this server does not offer the reactions capability (see `whinny reactions --list`)"), true
		}
		var reactionErr error
		if reactor, ok := client.(transport.RoomReactions); ok {
			reactionErr = reactor.SetRoomReactions(ctx, room.ID, messageID, emojis)
		} else {
			reactionErr = client.(transport.Reactions).SetReactions(ctx, messageID, emojis)
		}
		if reactionErr != nil {
			if usage := transportUsageError(reactionErr, "reactions: "); usage != nil {
				return usage, true
			}
			return OperationalErrorf("reactions: %v", reactionErr), false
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
	find := strings.ToLower(strings.Trim(strings.TrimSpace(inv.Flags["find"]), ":"))
	if inv.Flags["find"] != "" && find == "" {
		return nil, UsageErrorf("reactions: --find needs an emoji name or substring")
	}
	client, owned, err := d.connect(ctx, inv)
	if err != nil {
		return nil, err
	}
	if owned {
		defer client.Close()
	}
	reactions := supportsReactions(client)
	emoji, err := d.emojiCatalog(ctx, client)
	if err != nil {
		return nil, OperationalErrorf("emoji catalog: %v", err)
	}
	var names []string
	for name := range emoji {
		if find == "" || strings.Contains(strings.ToLower(name), find) {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	total := len(names)
	if find != "" && total > maxEmojiMatches {
		names = names[:maxEmojiMatches]
	}
	if inv.Bools["json"] {
		if find != "" {
			matches := make(map[string]transport.EmojiEntry, len(names))
			for _, name := range names {
				matches[name] = emoji[name]
			}
			return map[string]any{"reactions": reactions, "emoji": matches, "total": total}, nil
		}
		return map[string]any{"reactions": reactions, "emoji": emoji}, nil
	}
	var b strings.Builder
	if reactions {
		b.WriteString("reactions: supported (set replaces the bot's reactions; no emoji clears them)\n")
	} else {
		b.WriteString("reactions: not supported on this transport\n")
	}
	if len(names) == 0 {
		b.WriteString("emoji: none")
	} else {
		if len(names) > maxEmojiList {
			names = names[:maxEmojiList]
		}
		if len(names) < total {
			names = append(names, fmt.Sprintf("… (%d more)", total-len(names)))
		}
		b.WriteString(fmt.Sprintf("emoji: %s", strings.Join(names, " ")))
	}
	return strings.TrimSuffix(b.String(), "\n"), nil
}

func (d Deps) emojiCatalog(ctx context.Context, client RoomClient) (map[string]transport.EmojiEntry, error) {
	catalog, ok := client.(interface {
		EmojiCatalog(context.Context) (map[string]transport.EmojiEntry, error)
	})
	if !ok {
		return nil, nil
	}
	scoped, ok := client.(interface{ EmojiCatalogKey() string })
	if !ok {
		return catalog.EmojiCatalog(ctx)
	}
	key := "emoji_catalog:" + scoped.EmojiCatalogKey()
	st, owned, err := d.storeOwned()
	if err != nil {
		log.Printf("whinny: open emoji cache: %v", err)
		return catalog.EmojiCatalog(ctx)
	}
	if owned {
		defer st.Close()
	}
	var cached struct {
		Fetched time.Time                       `json:"fetched"`
		Emoji   map[string]transport.EmojiEntry `json:"emoji"`
	}
	raw, err := st.GetMeta(ctx, key)
	if err != nil {
		log.Printf("whinny: read emoji cache: %v", err)
		return catalog.EmojiCatalog(ctx)
	}
	now := d.now()
	if raw != "" && json.Unmarshal([]byte(raw), &cached) == nil && !cached.Fetched.After(now) && now.Sub(cached.Fetched) < emojiCatalogTTL {
		return cached.Emoji, nil
	}
	emoji, err := catalog.EmojiCatalog(ctx)
	if err != nil {
		return nil, err
	}
	cached.Fetched, cached.Emoji = now, emoji
	encoded, err := json.Marshal(cached)
	if err == nil {
		err = st.SetMeta(ctx, key, string(encoded))
	}
	if err != nil {
		log.Printf("whinny: write emoji cache: %v", err)
	}
	return emoji, nil
}

func supportsReactions(client RoomClient) bool {
	_, sets := client.(transport.Reactions)
	_, setsInRoom := client.(transport.RoomReactions)
	if !sets && !setsInRoom {
		return false
	}
	if caps, ok := client.(interface{ HasCapability(string) bool }); ok {
		return caps.HasCapability("reactions")
	}
	return true
}
