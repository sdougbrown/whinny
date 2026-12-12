package cli

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sdougbrown/whinny/internal/slack"
	"github.com/sdougbrown/whinny/internal/store"
)

func TestSlackReactionsCLI(t *testing.T) {
	const ts = "1700000000.000123"
	calls := make(chan string, 20)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer xoxb-test" {
			t.Errorf("missing bot authorization for %s", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/conversations.list":
			fmt.Fprint(w, `{"ok":true,"channels":[{"id":"C1","name":"general","is_member":true}]}`)
		case "/auth.test":
			fmt.Fprint(w, `{"ok":true,"user_id":"Ubot","team_id":"T1"}`)
		case "/reactions.get":
			if r.Method != "GET" || r.URL.Query().Get("channel") != "C1" || r.URL.Query().Get("timestamp") != ts {
				t.Errorf("reactions.get request = %s %s", r.Method, r.URL)
			}
			fmt.Fprint(w, `{"ok":true,"type":"message","message":{"reactions":[{"name":"eyes","users":["Ubot"],"count":7},{"name":"heart","users":["Uother"],"count":1}]}}`)
		case "/reactions.add", "/reactions.remove":
			var body map[string]string
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
			}
			if r.Method != "POST" || r.Header.Get("Content-Type") != "application/json" || body["channel"] != "C1" || body["timestamp"] != ts || len(body) != 3 {
				t.Errorf("%s request = %s %v", r.URL.Path, r.Method, body)
			}
			calls <- r.URL.Path + " " + body["name"]
			if body["name"] == "not-an-emoji" {
				fmt.Fprint(w, `{"ok":false,"error":"invalid_name"}`)
				return
			}
			if body["name"] == "tada" {
				fmt.Fprint(w, `{"ok":true}`)
				return
			}
			if r.URL.Path == "/reactions.add" {
				fmt.Fprint(w, `{"ok":false,"error":"already_reacted"}`)
			} else {
				fmt.Fprint(w, `{"ok":false,"error":"no_reaction"}`)
			}
		default:
			t.Errorf("unexpected request: %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	d, _, _ := reactionsDeps(t)
	d.Client = NewSlackClient(slack.NewClient("xoxb-test", slack.WithBaseURL(server.URL)))
	for _, tc := range []struct {
		name string
		args []string
		want []string
		exit int
		err  string
	}{
		{"replace", []string{":thumbsup:", "thumbsup"}, []string{"/reactions.add thumbsup", "/reactions.remove eyes"}, 0, ""},
		{"unchanged", []string{"eyes"}, nil, 0, ""},
		{"clear only own", nil, []string{"/reactions.remove eyes"}, 0, ""},
		{"Slack rejects unknown before removal", []string{"not-an-emoji"}, []string{"/reactions.add not-an-emoji"}, 2, "invalid_name"},
		{"partial write is a failed send", []string{"tada", "not-an-emoji"}, []string{"/reactions.add tada", "/reactions.add not-an-emoji"}, 1, "some reactions changed"},
		{"Unicode gives shortcode hint", []string{"👍"}, nil, 2, "Slack expects an emoji name"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out, stderr bytes.Buffer
			args := append([]string{"reactions", "--room", "general", "--message", ts, "--json"}, tc.args...)
			code := Run(App(d), args, &out, &stderr)
			if tc.err == "" {
				var result struct {
					RoomID  string `json:"room_id"`
					Cleared bool
				}
				if code != 0 || json.Unmarshal(out.Bytes(), &result) != nil || result.RoomID != "C1" || result.Cleared != (len(tc.args) == 0) {
					t.Errorf("exit %d: stdout=%q stderr=%q", code, &out, &stderr)
				}
			} else if code != tc.exit || !strings.Contains(stderr.String(), tc.err) {
				t.Fatalf("exit %d stderr=%q, want exit %d and %q", code, &stderr, tc.exit, tc.err)
			}
			var got []string
			for len(calls) > 0 {
				got = append(got, <-calls)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("writes = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestSlackEmojiSearchUsesLocalCache(t *testing.T) {
	var listCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		team := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/emoji.list":
			if r.Method != "GET" {
				t.Errorf("emoji.list method = %s, want GET", r.Method)
			}
			call := listCalls.Add(1)
			fmt.Fprintf(w, `{"ok":true,"emoji":{"party_%s_%d":"https://example.invalid/p.png","party_alias_%s":"alias:party","ignored":"https://example.invalid/no.png"}}`, team, call, team)
		default:
			t.Errorf("unexpected request: %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	d, _, _ := reactionsDeps(t)
	now := time.Now()
	d.Now = func() time.Time { return now }
	search := func(team, query string, want ...string) {
		t.Helper()
		d.Client = NewSlackClient(slack.NewClient(team, slack.WithBaseURL(server.URL)))
		var out, stderr bytes.Buffer
		if code := Run(App(d), []string{"reactions", "--list", "--find", query, "--json"}, &out, &stderr); code != 0 {
			t.Fatalf("exit %d: %s", code, &stderr)
		}
		var result struct {
			Reactions bool
			Emoji     map[string]struct {
				URL string `json:"url"`
			}
			Total int
		}
		if err := json.Unmarshal(out.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		if !result.Reactions || len(result.Emoji) != len(want) || result.Total != len(want) {
			t.Fatalf("search = %s, want %v", &out, want)
		}
		for _, name := range want {
			entry, ok := result.Emoji[name]
			if !ok {
				t.Errorf("search = %s, missing %q", &out, name)
				continue
			}
			wantURL := ""
			if strings.HasPrefix(name, "party_"+team+"_") {
				wantURL = "https://example.invalid/p.png"
			}
			if entry.URL != wantURL {
				t.Errorf("emoji %q URL = %q, want %q", name, entry.URL, wantURL)
			}
		}
	}
	search("T1", ":PARTY:", "party_T1_1", "party_alias_T1")
	search("T1", "party", "party_T1_1", "party_alias_T1")
	search("T1", "thumbs", "thumbsup", "thumbsdown")
	search("T2", "party", "party_T2_2", "party_alias_T2")
	now = now.Add(25 * time.Hour)
	search("T1", "party", "party_T1_3", "party_alias_T1")
	d.Store = nil
	d.OpenStore = func() (*store.Store, error) { return nil, errors.New("state store unavailable") }
	search("T1", "party", "party_T1_4", "party_alias_T1")
}
