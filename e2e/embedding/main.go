package main

import (
	"context"
	"fmt"
	"os"

	"github.com/sdougbrown/whinny"
	"github.com/sdougbrown/whinny/transport"
	"github.com/sdougbrown/whinny/wake"
)

type fixture struct{}

func (fixture) Close() {}
func (fixture) RoomList(context.Context, transport.RoomListParams) (transport.RoomListResult, error) {
	return transport.RoomListResult{Joined: []transport.Room{{ID: "room-1", Title: "general"}}}, nil
}
func (fixture) History(_ context.Context, p transport.HistoryParams) (transport.HistoryResult, error) {
	return transport.HistoryResult{Messages: []transport.Message{{MessageID: "history-1", RoomID: p.RoomID, Body: &transport.Body{Text: "earlier fixture"}}}}, nil
}
func (fixture) PostMessage(_ context.Context, p transport.PostParams) (transport.PostResult, error) {
	if p.RoomID != "room-1" || p.Body.Text != "hello fixture" {
		return transport.PostResult{}, fmt.Errorf("unexpected post: %+v", p)
	}
	return transport.PostResult{MessageID: "posted-1"}, nil
}
func (fixture) Events(context.Context) (<-chan transport.LinkEvent, error) {
	events := make(chan transport.LinkEvent, 1)
	events <- transport.LinkEvent{Kind: transport.KindMessage, RoomID: "room-1", Cursor: 1, Msg: wake.Msg{MessageID: "event-1", RoomID: "room-1", From: wake.From{UserID: "human", Name: "Human"}, Text: "deploy fixture"}}
	close(events)
	return events, nil
}
func (fixture) Replay(context.Context, string, int64, int) ([]transport.LinkEvent, error) {
	return nil, nil
}
func (fixture) Rooms(context.Context) ([]transport.RoomRef, error) {
	return []transport.RoomRef{{ID: "room-1", Title: "general"}}, nil
}

func main() {
	provider := transport.Provider{
		ToolEnv: []string{"WHINNY_FIXTURE_TOKEN"},
		Resolve: func(in transport.Inputs) (transport.Settings, error) {
			if in.Env("WHINNY_FIXTURE_TOKEN") != "fixture-token" {
				return transport.Settings{}, fmt.Errorf("fixture token missing")
			}
			return transport.Settings{}, nil
		},
		Open: func(context.Context, transport.Settings) (transport.Transport, error) { return fixture{}, nil },
	}
	app, err := whinny.New(whinny.Config{Name: "fixture", Transports: map[string]transport.Provider{"fixture": provider}})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	os.Exit(app.Run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}
