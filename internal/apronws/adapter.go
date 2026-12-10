package apronws

import (
	"context"
	"errors"

	"github.com/sdougbrown/whinny/internal/transport"
)

type RoomClient struct{ *Client }

func (c RoomClient) SetReactions(ctx context.Context, messageID string, emojis []string) error {
	err := c.Client.SetReactions(ctx, messageID, emojis)
	var server *Error
	if errors.As(err, &server) && server.Code == CodeInvalidParams {
		return &transport.InputError{Message: server.Message}
	}
	return err
}

func (c RoomClient) PostMessage(ctx context.Context, p transport.PostParams) (transport.PostResult, error) {
	r, err := c.Client.PostMessage(ctx, p)
	return transport.PostResult{MessageID: r.MessageID}, err
}

func (c RoomClient) History(ctx context.Context, p transport.HistoryParams) (transport.HistoryResult, error) {
	r, err := c.Client.History(ctx, p)
	if err != nil {
		return transport.HistoryResult{}, err
	}
	out := transport.HistoryResult{Messages: r.Messages, LatestLogID: r.LatestLogID}
	if r.Reactions != nil {
		out.Reactions = make([]transport.ReactionsRecord, 0, len(r.Reactions))
	}
	for _, rec := range r.Reactions {
		out.Reactions = append(out.Reactions, Reaction(rec))
	}
	return out, nil
}

func (c RoomClient) SetReactions(ctx context.Context, msg string, emojis []string) error {
	err := c.Client.SetReactions(ctx, msg, emojis)
	var refused *Error
	if errors.As(err, &refused) && refused.Code == CodeInvalidParams {
		return &transport.InputError{Message: refused.Message}
	}
	return err
}

func Reaction(r ReactionsRecord) transport.ReactionsRecord {
	return r.ReactionsRecord
}

func (c RoomClient) RoomList(ctx context.Context, _ transport.RoomListParams) (transport.RoomListResult, error) {
	r, err := c.Client.RoomList(ctx, RoomListParams{})
	if err != nil {
		return transport.RoomListResult{}, err
	}
	return transport.RoomListResult{Joined: r.Joined, NotJoined: r.NotJoined}, nil
}

func (c RoomClient) CreateThread(ctx context.Context, p transport.CreateThreadParams) (transport.Room, error) {
	return c.Client.CreateThread(ctx, p)
}
