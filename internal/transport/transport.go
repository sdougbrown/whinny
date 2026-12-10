package transport

import "context"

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

type Reactions interface {
	SetReactions(context.Context, string, []string) error
}

type Transport interface {
	Rooms
	Link
}

type Settings struct {
	URL, Token, BotToken, AppToken, SlackBaseURL string
	Listen                                       bool
	Values                                       map[string]string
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
	Resolve func(Inputs) (Settings, error)
	Open    Open
	Images  func(Settings) (ImageFetcher, error)
	ToolEnv []string
}

// InputError reports invalid caller-controlled transport settings or arguments.
type InputError struct{ Message string }

func (e *InputError) Error() string { return e.Message }
