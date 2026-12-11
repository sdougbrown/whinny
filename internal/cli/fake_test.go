package cli

import (
	"context"

	"github.com/sdougbrown/cli-contract"
	"github.com/sdougbrown/whinny/internal/transport"
)

// fakeClient is a deterministic RoomClient for handler tests.
type fakeClient struct {
	joined      []transport.Room
	notJoined   []transport.Room
	posts       []transport.PostParams
	threads     []transport.CreateThreadParams
	histories   []transport.HistoryParams
	history     transport.HistoryResult
	joinedRooms []string
	postID      string
	threadID    string
	closeCalls  int
	postErr     error
	// reactionSets records SetReactions calls in order.
	reactionSets    []reactionSetCall
	setReactionsErr error
	emojiCatalog    map[string]transport.EmojiEntry
	capabilities    []string
}

// reactionSetCall is one recorded SetReactions call.
type reactionSetCall struct {
	MessageID string
	Emojis    []string
}

func (f *fakeClient) PostMessage(_ context.Context, p transport.PostParams) (transport.PostResult, error) {
	if f.postErr != nil {
		return transport.PostResult{}, f.postErr
	}
	f.posts = append(f.posts, p)
	return transport.PostResult{MessageID: f.postID}, nil
}

func (f *fakeClient) History(_ context.Context, p transport.HistoryParams) (transport.HistoryResult, error) {
	f.histories = append(f.histories, p)
	return f.history, nil
}

func (f *fakeClient) RoomList(_ context.Context, _ transport.RoomListParams) (transport.RoomListResult, error) {
	return transport.RoomListResult{Joined: f.joined, NotJoined: f.notJoined}, nil
}

func (f *fakeClient) CreateThread(_ context.Context, p transport.CreateThreadParams) (transport.Room, error) {
	f.threads = append(f.threads, p)
	return transport.Room{ID: f.threadID, Title: p.Title, ParentRoomID: p.ParentRoomID}, nil
}

func (f *fakeClient) JoinRoom(_ context.Context, id string) error {
	f.joinedRooms = append(f.joinedRooms, id)
	return nil
}

func (f *fakeClient) SetReactions(_ context.Context, messageID string, emojis []string) error {
	if f.setReactionsErr != nil {
		return f.setReactionsErr
	}
	f.reactionSets = append(f.reactionSets, reactionSetCall{MessageID: messageID, Emojis: emojis})
	return nil
}

func (f *fakeClient) HasCapability(name string) bool {
	for _, c := range f.capabilities {
		if c == name {
			return true
		}
	}
	return false
}

func (f *fakeClient) EmojiCatalog(_ context.Context) (map[string]transport.EmojiEntry, error) {
	return f.emojiCatalog, nil
}

func (f *fakeClient) Close() { f.closeCalls++ }

// testDeps builds Deps around a fake client with an empty env.
func testDeps(c *fakeClient) Deps {
	return Deps{Client: c, Env: func(string) string { return "" }}
}

func inv(command string, args []string, flags map[string]string, bools map[string]bool) clicontract.Invocation {
	return clicontract.Invocation{
		Command: command,
		Args:    args,
		Flags:   flags,
		Bools:   bools,
	}
}
