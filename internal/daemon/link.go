package daemon

import "github.com/sdougbrown/whinny/internal/transport"

const (
	KindMessage  = transport.KindMessage
	KindReaction = transport.KindReaction
)

type Link = transport.Link
type LinkEvent = transport.LinkEvent
type RoomRef = transport.RoomRef
