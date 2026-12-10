package apronws

import (
	"context"

	"github.com/sdougbrown/whinny/internal/transport"
)

type RoomClient struct{ *Client }

func (c RoomClient) PostMessage(ctx context.Context, p transport.PostParams) (transport.PostResult, error) {
	body := Body{Text: p.Body.Text, Mentions: p.Body.Mentions, Embeds: p.Body.Embeds}
	var reply *ReplyTo
	if p.ReplyTo != nil {
		reply = &ReplyTo{MessageID: p.ReplyTo.MessageID}
	}
	r, err := c.Client.PostMessage(ctx, PostParams{RoomID: p.RoomID, Body: body, ReplyTo: reply})
	return transport.PostResult{MessageID: r.MessageID, Raw: r.Raw}, err
}

func (c RoomClient) History(ctx context.Context, p transport.HistoryParams) (transport.HistoryResult, error) {
	r, err := c.Client.History(ctx, HistoryParams{RoomID: p.RoomID, Limit: p.Limit})
	if err != nil {
		return transport.HistoryResult{}, err
	}
	out := transport.HistoryResult{Rooms: r.Rooms, LatestLogID: transport.LogID(r.LatestLogID), Raw: r.Raw}
	if r.Messages != nil {
		out.Messages = make([]transport.Message, 0, len(r.Messages))
	}
	for _, m := range r.Messages {
		v := transport.Message{MessageID: m.MessageID, LogID: transport.LogID(m.LogID), RoomID: m.RoomID, From: transport.From{UserID: m.From.UserID, Name: m.From.Name}, Deleted: m.Deleted, Ext: m.Ext}
		if m.PrevLogID != nil {
			id := transport.LogID(*m.PrevLogID)
			v.PrevLogID = &id
		}
		if m.Body != nil {
			v.Body = &transport.Body{Text: m.Body.Text, Mentions: m.Body.Mentions, Embeds: m.Body.Embeds}
		}
		if m.ReplyTo != nil {
			v.ReplyTo = &transport.ReplyTo{MessageID: m.ReplyTo.MessageID}
		}
		out.Messages = append(out.Messages, v)
	}
	if r.Reactions != nil {
		out.Reactions = make([]transport.ReactionsRecord, 0, len(r.Reactions))
	}
	for _, rec := range r.Reactions {
		out.Reactions = append(out.Reactions, Reaction(rec))
	}
	return out, nil
}

func Reaction(r ReactionsRecord) transport.ReactionsRecord {
	out := transport.ReactionsRecord{LogID: transport.LogID(r.LogID), MessageID: r.MessageID, RoomID: r.RoomID, Raw: r.Raw}
	if r.Reactions != nil {
		out.Reactions = make([]transport.ReactionSet, 0, len(r.Reactions))
	}
	for _, s := range r.Reactions {
		out.Reactions = append(out.Reactions, transport.ReactionSet{From: transport.From{UserID: s.From.UserID, Name: s.From.Name}, Emojis: s.Emojis})
	}
	return out
}

func (c RoomClient) RoomList(ctx context.Context, p transport.RoomListParams) (transport.RoomListResult, error) {
	r, err := c.Client.RoomList(ctx, RoomListParams{Filter: p.Filter, Members: p.Members, LatestLogID: LogID(p.LatestLogID)})
	if err != nil {
		return transport.RoomListResult{}, err
	}
	out := transport.RoomListResult{Raw: r.Raw}
	if r.Joined != nil {
		out.Joined = make([]transport.Room, 0, len(r.Joined))
	}
	for _, v := range r.Joined {
		out.Joined = append(out.Joined, transport.Room{ID: v.ID, Title: v.Title, ParentRoomID: v.ParentRoomID})
	}
	if r.NotJoined != nil {
		out.NotJoined = make([]transport.Room, 0, len(r.NotJoined))
	}
	for _, v := range r.NotJoined {
		out.NotJoined = append(out.NotJoined, transport.Room{ID: v.ID, Title: v.Title, ParentRoomID: v.ParentRoomID})
	}
	return out, nil
}

func (c RoomClient) CreateThread(ctx context.Context, p transport.CreateThreadParams) (transport.Room, error) {
	r, err := c.Client.CreateThread(ctx, CreateThreadParams{ParentRoomID: p.ParentRoomID, Title: p.Title})
	return transport.Room{ID: r.ID, Title: r.Title, ParentRoomID: r.ParentRoomID}, err
}
