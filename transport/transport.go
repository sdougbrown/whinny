// Package transport defines the chat operations and events used by Whinny.
package transport

import t "github.com/sdougbrown/whinny/internal/transport"

var ErrInvalidEvent = t.ErrInvalidEvent

const (
	MaxWatchTTLSeconds = t.MaxWatchTTLSeconds
	KindMessage        = t.KindMessage
	KindReaction       = t.KindReaction
	TrustOwner         = t.TrustOwner
	TrustOther         = t.TrustOther
	TrustBot           = t.TrustBot
)

type (
	Tail               = t.Tail
	TailObserver       = t.TailObserver
	ThreadPolicy       = t.ThreadPolicy
	Transport          = t.Transport
	Provider           = t.Provider
	Open               = t.Open
	Inputs             = t.Inputs
	Settings           = t.Settings
	InputError         = t.InputError
	Rooms              = t.Rooms
	Link               = t.Link
	LinkEvent          = t.LinkEvent
	RoomRef            = t.RoomRef
	ImageFetcher       = t.ImageFetcher
	Joiner             = t.Joiner
	ThreadCreator      = t.ThreadCreator
	ThreadReader       = t.ThreadReader
	ThreadRooms        = t.ThreadRooms
	Reactions          = t.Reactions
	RoomReactions      = t.RoomReactions
	Room               = t.Room
	Body               = t.Body
	From               = t.From
	ReplyTo            = t.ReplyTo
	Message            = t.Message
	LogID              = t.LogID
	HistoryParams      = t.HistoryParams
	HistoryResult      = t.HistoryResult
	RoomListParams     = t.RoomListParams
	RoomListResult     = t.RoomListResult
	PostParams         = t.PostParams
	PostResult         = t.PostResult
	CreateThreadParams = t.CreateThreadParams
	ReactionSet        = t.ReactionSet
	ReactionsRecord    = t.ReactionsRecord
	EmojiEntry         = t.EmojiEntry
)
