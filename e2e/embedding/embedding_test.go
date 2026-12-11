package main

import (
	"bytes"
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

	"github.com/sdougbrown/cli-contract"
	"github.com/sdougbrown/whinny"
	"github.com/sdougbrown/whinny/guard"
	"github.com/sdougbrown/whinny/store"
	"github.com/sdougbrown/whinny/transport"
	"github.com/sdougbrown/whinny/transport/slack"
	"github.com/sdougbrown/whinny/wake"
)

func TestProviderSettingsReachOpen(t *testing.T) {
	const key = "WHINNY_FIXTURE_ADDRESS"
	const address = "fixture.example"
	app, err := whinny.New(whinny.Config{
		Env: func(name string) string {
			if name == key {
				return address
			}
			return ""
		},
		Transports: map[string]transport.Provider{"fixture": {
			Resolve: func(in transport.Inputs) (transport.Settings, error) {
				return transport.Settings{Values: map[string]string{"address": in.Env(key)}}, nil
			},
			Open: func(_ context.Context, settings transport.Settings) (transport.Transport, error) {
				if settings.Values["address"] != address {
					return nil, fmt.Errorf("open did not receive the resolved fixture address")
				}
				return fixture{}, nil
			},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	if code := app.Run([]string{"rooms"}, nil, &stdout, &stderr); code != 0 || !strings.Contains(stdout.String(), "general") {
		t.Fatalf("rooms exited %d; stdout=%q stderr=%q", code, &stdout, &stderr)
	}
}

func TestMultipleProvidersRequireAnExplicitDefault(t *testing.T) {
	provider := transport.Provider{Open: func(context.Context, transport.Settings) (transport.Transport, error) {
		t.Fatal("New should not open a transport")
		return nil, nil
	}}
	_, err := whinny.New(whinny.Config{Transports: map[string]transport.Provider{"first": provider, "second": provider}})
	if err == nil || !strings.Contains(err.Error(), "DefaultTransport") {
		t.Fatalf("New = %v, want an error explaining how to select a default", err)
	}
}

func TestNewRejectsConflictingProviderFlags(t *testing.T) {
	provider := func(flag string) transport.Provider {
		return transport.Provider{
			OperatorFlags: []clicontract.Flag{{Name: flag, Kind: clicontract.String, Usage: "fixture operator setting"}},
			Open: func(context.Context, transport.Settings) (transport.Transport, error) {
				t.Fatal("New should not open a transport")
				return nil, nil
			},
		}
	}
	for _, tc := range []struct {
		name string
		flag string
	}{
		{"provider flag", "url"},
		{"command flag", "room"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := whinny.New(whinny.Config{DefaultTransport: "first", Transports: map[string]transport.Provider{
				"first": provider("url"), "second": provider(tc.flag),
			}})
			if err == nil || !strings.Contains(err.Error(), `transport "second"`) || !strings.Contains(err.Error(), tc.flag) {
				t.Fatalf("New = %v, want the conflicting transport and flag %q", err, tc.flag)
			}
		})
	}
}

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
		cmd.Env = append(os.Environ(), "WHINNY_DB="+filepath.Join(dir, "state.db"), "WHINNY_TRANSPORT=fixture", "WHINNY_CONFIG="+filepath.Join(dir, "daemon.json"), "WHINNY_FIXTURE_TOKEN=fixture-token")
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
