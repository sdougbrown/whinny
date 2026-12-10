package slacklink

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/sdougbrown/whinny/internal/transport"
)

func TestOpenWithoutListen(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/chat.postMessage" {
			t.Errorf("unexpected request: %s", r.URL.Path)
		}
		fmt.Fprint(w, `{"ok":true,"ts":"123"}`)
	}))
	defer server.Close()
	p, err := OpenTransport(context.Background(), transport.Settings{BotToken: "bot", SlackBaseURL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if _, err := p.Events(context.Background()); err == nil {
		t.Fatal("Events without socket succeeded")
	}
	got, err := p.PostMessage(context.Background(), transport.PostParams{RoomID: "C", Body: transport.Body{Text: "hello"}})
	if err != nil || got.MessageID != "123" {
		t.Fatalf("post = %+v, %v", got, err)
	}
}

func TestOpenListenOwnsSocket(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprint(fail), func(t *testing.T) {
			closed := make(chan struct{})
			var server *httptest.Server
			server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/apps.connections.open":
					fmt.Fprintf(w, `{"ok":true,"url":%q}`, "ws"+strings.TrimPrefix(server.URL, "http")+"/socket")
				case "/auth.test":
					if fail {
						fmt.Fprint(w, `{"ok":false,"error":"invalid_auth"}`)
					} else {
						fmt.Fprint(w, `{"ok":true,"user_id":"U1","bot_id":"B1"}`)
					}
				case "/socket":
					c, err := websocket.Accept(w, r, nil)
					if err != nil {
						return
					}
					defer c.CloseNow()
					_, _, _ = c.Read(context.Background())
					close(closed)
				default:
					t.Errorf("unexpected request %s", r.URL.Path)
				}
			}))
			defer server.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			p, err := OpenTransport(ctx, transport.Settings{BotToken: "bot", AppToken: "app", SlackBaseURL: server.URL, Listen: true})
			if fail {
				if err == nil {
					p.Close()
					t.Fatal("expected auth failure")
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				if id := p.(interface{ SelfUserID() string }).SelfUserID(); id != "U1" {
					t.Fatalf("identity %q", id)
				}
				p.Close()
			}
			select {
			case <-closed:
			case <-ctx.Done():
				t.Fatal("socket not closed")
			}
		})
	}
}
