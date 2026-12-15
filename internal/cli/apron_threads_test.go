package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/sdougbrown/whinny/internal/apronws"
	"github.com/sdougbrown/whinny/internal/apronws/apronfake"
	"github.com/sdougbrown/whinny/internal/transport"
)

func TestApronThreadDiscovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	f := apronfake.New(t)
	go func() {
		conn, err := f.WaitConn(1)
		if err != nil {
			f.ReportError(err)
			return
		}
		if err := conn.Handshake(ctx, 30); err != nil {
			f.ReportError(err)
			return
		}
		for {
			req, err := conn.RecvFrame(ctx)
			if err != nil {
				return
			}
			var p map[string]any
			if err := json.Unmarshal(req.Params, &p); err != nil {
				f.ReportError(err)
				return
			}
			reply := map[string]any{"id": req.ID}
			switch {
			case req.Method == "room_list" && (p["parent_room_id"] == "general" || p["room_id"] == "thread1"):
				reply["result"] = map[string]any{"not_joined": []transport.Room{{ID: "thread1", ParentRoomID: "general", Title: "Deploy"}}}
			case req.Method == "room_list" && (p["room_id"] != nil || p["parent_room_id"] != nil):
				reply["error"] = map[string]any{"code": -32602, "message": "Unknown room"}
			case req.Method == "room_list":
				reply["result"] = map[string]any{"joined": []transport.Room{{ID: "other", Title: "thread1"}, {ID: "main", Title: "Lobby"}}}
			case req.Method == "history":
				reply["result"] = map[string]any{"messages": []map[string]any{{"room_id": p["room_id"], "message_id": "m1", "body": map[string]string{"text": "hello"}}}}
			default:
				f.ReportError(fmt.Errorf("unexpected request %q", req.Method))
				return
			}
			if err := conn.SendFrame(reply); err != nil {
				f.ReportError(err)
				return
			}
		}
	}()
	client, err := apronws.Connect(ctx, apronws.Options{URL: f.WSURL(), Token: "test-token"})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	d := Deps{Client: apronws.RoomClient{Client: client}}
	list := inv("rooms", nil, map[string]string{"parent": "general"}, map[string]bool{"json": true})
	out, err := RoomsHandler(d)(ctx, list, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	threads := out.(map[string]any)["not_joined"].([]transport.Room)
	if len(threads) != 1 || threads[0].ParentRoomID != "general" || threads[0].ID != "thread1" {
		t.Errorf("unjoined threads = %+v", threads)
	}
	for query, want := range map[string]string{"thread1": "thread1", "Lobby": "main"} {
		out, err := HistoryHandler(d)(ctx, inv("history", nil, map[string]string{"room": query}, map[string]bool{"json": true}), io.Discard)
		if err != nil {
			t.Fatal(err)
		}
		msgs := out.([]historyMessage)
		if len(msgs) != 1 || msgs[0].RoomID != want {
			t.Errorf("history for %q = %+v, want room %q", query, msgs, want)
		}
	}
	list.Flags["parent"] = "missing"
	if _, err := RoomsHandler(d)(ctx, list, io.Discard); err == nil || !strings.Contains(err.Error(), "--parent: Unknown room") {
		t.Errorf("missing parent: %v", err)
	}
	f.CheckErrors(t)
}

func TestRoomsUnsupportedParent(t *testing.T) {
	d, _ := historyDeps()
	_, err := RoomsHandler(d)(t.Context(), inv("rooms", nil, map[string]string{"parent": "general"}, nil), io.Discard)
	if err == nil || !strings.Contains(err.Error(), "--parent") {
		t.Fatalf("expected unsupported --parent, got %v", err)
	}
}
