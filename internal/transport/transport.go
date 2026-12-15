package transport

import (
	"context"
	"github.com/sdougbrown/cli-contract"
)

const DefaultApronURL = "ws://127.0.0.1:8070/ws"

type Rooms interface {
	PostMessage(context.Context, PostParams) (PostResult, error)
	History(context.Context, HistoryParams) (HistoryResult, error)
	RoomList(context.Context, RoomListParams) (RoomListResult, error)
	Close()
}

type Joiner interface {
	JoinRoom(context.Context, string) error
}

type ThreadCreator interface {
	CreateThread(context.Context, CreateThreadParams) (Room, error)
}

type ThreadReader interface {
	ThreadHistory(ctx context.Context, params HistoryParams, threadID string) (HistoryResult, error)
}

// ThreadRooms discovers child rooms that the default room list omits.
type ThreadRooms interface {
	ListThreads(ctx context.Context, parentRoomID string) (RoomListResult, error)
	RoomByID(ctx context.Context, roomID string) (Room, bool, error)
}

type Reactions interface {
	SetReactions(context.Context, string, []string) error
}

type RoomReactions interface {
	SetRoomReactions(ctx context.Context, roomID, messageID string, emojis []string) error
}

type Transport interface {
	Rooms
	Link
}

type Settings struct {
	URL, Token, BotToken, AppToken, SlackBaseURL string
	Listen                                       bool
	// Values carries provider-specific settings from Resolve to Open.
	Values map[string]string
}

type Open func(context.Context, Settings) (Transport, error)

type ImageFetcher interface {
	Fetch(context.Context, string) ([]byte, string, error)
}

type Inputs struct {
	Env    func(string) string
	Flag   func(string) string
	Listen bool
}

// Provider resolves host settings and opens the selected transport.
type Provider struct {
	Resolve       func(Inputs) (Settings, error)
	Open          Open
	Images        func(Settings) (ImageFetcher, error)
	ToolEnv       []string
	OperatorFlags []clicontract.Flag
}
