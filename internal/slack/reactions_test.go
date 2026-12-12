package slack

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestEmojiListLargeWorkspace(t *testing.T) {
	const count = 6000
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		emoji := make(map[string]string, count)
		for i := range count {
			emoji[fmt.Sprintf("emoji_%d", i)] = "https://emoji.slack-edge.com/T123/" + strings.Repeat("x", 170) + ".png"
		}
		if err := json.NewEncoder(w).Encode(map[string]any{"ok": true, "emoji": emoji}); err != nil {
			t.Error(err)
		}
	}))
	defer server.Close()
	client := NewClient("xoxb-test", WithBaseURL(server.URL))
	got, err := client.EmojiList(t.Context())
	if err != nil || len(got) != count {
		t.Fatalf("emoji.list returned %d names and %v; want %d names", len(got), err, count)
	}
}
