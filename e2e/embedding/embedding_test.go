package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sdougbrown/whinny"
	"github.com/sdougbrown/whinny/guard"
	"github.com/sdougbrown/whinny/store"
	"github.com/sdougbrown/whinny/transport"
	"github.com/sdougbrown/whinny/transport/slack"
	"github.com/sdougbrown/whinny/wake"
)

func TestEmbeddedBinary(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "fixture")
	build := exec.Command("go", "build", "-o", bin, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	deps := exec.Command("go", "list", "-deps", ".")
	out, err := deps.CombinedOutput()
	if err != nil {
		t.Fatalf("deps: %v\n%s", err, out)
	}
	for _, name := range []string{"github.com/sdougbrown/whinny/transport/apron", "github.com/sdougbrown/whinny/transport/slack", "github.com/sdougbrown/whinny/internal/apronlink", "github.com/sdougbrown/whinny/internal/slacklink"} {
		for _, dep := range strings.Fields(string(out)) {
			if dep == name {
				t.Fatalf("unexpected linked dependency %s", name)
			}
		}
	}
	run := func(args ...string) string {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, bin, args...)
		cmd.Env = append(os.Environ(), "WHINNY_DB="+filepath.Join(dir, "state.db"), "WHINNY_TRANSPORT=fixture", "WHINNY_CONFIG="+filepath.Join(dir, "daemon.json"))
		out, err := cmd.Output()
		if err != nil {
			if exit, ok := err.(*exec.ExitError); ok {
				t.Fatalf("%v: %v\n%s\n%s", args, err, out, exit.Stderr)
			}
			t.Fatalf("%v: %v\n%s", args, err, out)
		}
		return string(out)
	}
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"rooms", "--json"}, "general"},
		{[]string{"history", "--room", "general", "--json"}, "earlier fixture"},
		{[]string{"post", "--room", "general", "hello fixture", "--json"}, "posted-1"},
		{[]string{"watch", "add", "--room", "general", "--pattern", "deploy"}, ""},
		{[]string{"watch", "list", "--json"}, "deploy"},
	} {
		if got := run(tc.args...); !strings.Contains(got, tc.want) {
			t.Fatalf("%v: %s missing %q", tc.args, got, tc.want)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "daemon.json"), []byte(`{"self":{"user_id":"fixture-bot","name":"WhinnyBot"}}`), 0600); err != nil {
		t.Fatal(err)
	}
	got := run("daemon", "--deliver", "feed")
	var rec whinny.FeedRecord
	if err := json.Unmarshal([]byte(got), &rec); err != nil {
		t.Fatalf("feed %q: %v", got, err)
	}
	if !strings.Contains(rec.Text, "deploy fixture") || !strings.HasPrefix(rec.Text, "[wake kind=watch ") {
		t.Fatalf("feed: %+v", rec)
	}
	cmd := exec.Command(bin, "rooms")
	cmd.Env = append(os.Environ(), "WHINNY_TRANSPORT=slack", "WHINNY_DB="+filepath.Join(dir, "state.db"))
	out, err = cmd.CombinedOutput()
	if err == nil || !strings.Contains(string(out), `not linked into this binary`) {
		t.Fatalf("unlinked: %v %s", err, out)
	}
}

func TestPublicSlackTransport(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/chat.postMessage" || r.Header.Get("Authorization") != "Bearer fake-token" {
			t.Errorf("request: %s %s", r.URL.Path, r.Header.Get("Authorization"))
		}
		fmt.Fprint(w, `{"ok":true,"ts":"123"}`)
	}))
	defer srv.Close()
	p, err := slack.New().Open(context.Background(), transport.Settings{BotToken: "fake-token", SlackBaseURL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	got, err := p.PostMessage(context.Background(), transport.PostParams{RoomID: "room", Body: transport.Body{Text: "hello"}})
	if err != nil || got.MessageID != "123" {
		t.Fatalf("post: %+v %v", got, err)
	}
}

func TestPublicPolicyAndPersonaIsolation(t *testing.T) {
	ctx := context.Background()
	a, err := store.Open(filepath.Join(t.TempDir(), "alice.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := store.Open(filepath.Join(t.TempDir(), "bob.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	now := time.Unix(1700000000, 0)
	chain := guard.NewChain(guard.Config{PerMinute: 1})
	evaluate := func(s store.State) (guard.Denial, bool) {
		return chain.Evaluate(guard.GuardInput{Now: now, Bucket: guard.NewStoreBucket(s, 1)})
	}
	if d, denied := evaluate(a); denied {
		t.Fatalf("alice first: %+v", d)
	}
	if d, denied := evaluate(a); !denied || d.Kind != guard.KindRefusedRateLimit {
		t.Fatalf("alice second: %+v %v", d, denied)
	}
	if d, denied := evaluate(b); denied {
		t.Fatalf("bob isolated: %+v", d)
	}
	decision := wake.Evaluate(ctx, wake.In{Self: wake.Self{UserID: "bot", Name: "Bot"}, Msg: wake.Msg{RoomID: "room", From: wake.From{UserID: "human"}, Text: "deploy now"}, Watches: []wake.Watch{{ID: "w1", RoomID: "room", Kind: wake.WatchKindPattern, Pattern: "deploy"}}})
	if !decision.Wake || decision.Kind != wake.KindWatch || len(decision.Watches) != 1 || decision.Watches[0].ID != "w1" {
		t.Fatalf("decision: %+v", decision)
	}
}
