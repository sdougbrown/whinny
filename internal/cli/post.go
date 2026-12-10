package cli

import (
	"context"
	"errors"
	"io"
	"os"
	"strconv"
	"strings"

	"github.com/sdougbrown/cli-contract"
	"github.com/sdougbrown/whinny/guard"
	"github.com/sdougbrown/whinny/internal/store"
	"github.com/sdougbrown/whinny/internal/transport"
)

// DefaultRatePerMinute is the send-path rate limit when
// WHINNY_RATE_PER_MINUTE is unset.
const DefaultRatePerMinute = 20

// PostHandler runs `whinny post`: it evaluates the send-path guard
// chain, resolves the target room, posts (creating a thread first when
// --thread-of is set), and joins the posted room.
func PostHandler(d Deps) clicontract.HandleFunc {
	return func(ctx context.Context, inv clicontract.Invocation, _ io.Writer) (any, error) {
		if len(inv.Args) == 0 {
			return nil, UsageErrorf("post: missing text")
		}
		text := inv.Args[0]
		if text == "-" {
			r := d.Stdin
			if r == nil {
				r = os.Stdin
			}
			b, err := io.ReadAll(r)
			if err != nil {
				return nil, OperationalErrorf("post: read stdin: %v", err)
			}
			text = strings.TrimRight(string(b), " \t\r\n")
		}
		if text == "" {
			return nil, UsageErrorf("post: empty text")
		}
		replyTo := inv.Flags["reply-to"]
		threadOf := inv.Flags["thread-of"]
		if replyTo != "" && threadOf != "" {
			return nil, UsageErrorf("post: --reply-to and --thread-of are mutually exclusive")
		}
		// Guard: evaluate the send-path guard chain before connecting.
		// A denial is a non-zero exit carrying the typed denial text.
		// The store stays open for the whole handler so a failed send
		// can refund the consumed rate token.
		st, owned, err := d.storeOwned()
		if err != nil {
			return nil, err
		}
		if owned {
			defer st.Close()
		}
		var client RoomClient
		var postRoom, outRoomID string
		var res transport.PostResult
		var clientOwned bool
		err = d.send(ctx, st, func() (error, bool) {
			client, clientOwned, err = d.connect(ctx, inv)
			if err != nil {
				// Connect-stage usage errors (missing slack token,
				// unknown transport) are caller mistakes, not bad send
				// outcomes: refund without counting toward the breaker.
				if usage := transportUsageError(err, ""); usage != nil {
					return usage, true
				}
				return err, false
			}
			rooms, err := client.RoomList(ctx, transport.RoomListParams{})
			if err != nil {
				return OperationalErrorf("room list: %v", err), false
			}
			room, err := ResolveRoom(rooms.Joined, rooms.NotJoined, inv.Flags["room"])
			if err != nil {
				// ResolveRoom only returns *RoomError (usage errors the
				// caller can fix from the message) or nil — never a send-
				// path failure — so refund without counting toward the
				// breaker.
				return err, true
			}
			postRoom = room.ID
			if threadOf != "" {
				creator, ok := client.(transport.ThreadCreator)
				if !ok {
					return UsageErrorf("thread rooms are not supported on this transport"), true
				}
				t, err := creator.CreateThread(ctx, transport.CreateThreadParams{
					ParentRoomID: room.ID,
					Title:        threadTitle(text),
				})
				if err != nil {
					// A usage error (the slack transport's permanent
					// "threads are not rooms" refusal, for one) is a
					// caller mistake, not a bad send outcome: refund
					// without counting toward the breaker, matching
					// ResolveRoom.
					if usage := transportUsageError(err, ""); usage != nil {
						return usage, true
					}
					return OperationalErrorf("create thread: %v", err), false
				}
				postRoom = t.ID
				outRoomID = t.ID
			}
			var rt *transport.ReplyTo
			if anchor := replyTo; anchor != "" {
				rt = &transport.ReplyTo{MessageID: anchor}
			} else if threadOf != "" {
				// The thread's first reply carries the parent message.
				rt = &transport.ReplyTo{MessageID: threadOf}
			}
			res, err = client.PostMessage(ctx, transport.PostParams{
				RoomID:  postRoom,
				Body:    transport.Body{Text: text},
				ReplyTo: rt,
			})
			if err != nil {
				return OperationalErrorf("post: %v", err), false
			}
			return nil, false
		})
		if clientOwned {
			defer client.Close()
		}
		if err != nil {
			return nil, err
		}
		if joiner, ok := client.(transport.Joiner); ok {
			if err := joiner.JoinRoom(ctx, postRoom); err != nil {
				return nil, OperationalErrorf("join %s: %v", postRoom, err)
			}
		}

		if inv.Bools["json"] {
			out := map[string]any{"message_id": res.MessageID}
			if outRoomID != "" {
				out["room_id"] = outRoomID
			}
			return out, nil
		}
		return res.MessageID, nil
	}
}

const breakerTripThreshold = 5

func (d Deps) send(ctx context.Context, st *store.Store, operation func() (error, bool)) error {
	var operationErr error
	denial, err := guard.Send(ctx, st, func() (int, error) {
		perMinute := DefaultRatePerMinute
		if v := d.env()("WHINNY_RATE_PER_MINUTE"); v != "" {
			n, err := strconv.Atoi(v)
			if err != nil || n <= 0 {
				return 0, UsageErrorf("post: WHINNY_RATE_PER_MINUTE must be a positive integer, got %q", v)
			}
			perMinute = n
		}
		return perMinute, nil
	}, d.now, func() (error, bool) {
		err, skip := operation()
		operationErr = err
		return err, skip
	})
	if denial.Kind != "" {
		return OperationalErrorf("%s: %s", denial.Kind, denial.Text)
	}
	if err != nil {
		if operationErr != nil {
			return operationErr
		}
		var cliErr *Error
		if errors.As(err, &cliErr) {
			return err
		}
		return OperationalErrorf("%v", err)
	}
	return nil
}

// threadTitle is the first line of the text, truncated to 80 runes.
func threadTitle(text string) string {
	line := text
	if i := strings.IndexByte(line, '\n'); i >= 0 {
		line = line[:i]
	}
	line = strings.TrimSpace(line)
	r := []rune(line)
	if len(r) > 80 {
		r = r[:80]
	}
	return string(r)
}
