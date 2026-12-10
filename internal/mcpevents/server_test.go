package mcpevents

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const alice = "alice-test-bearer-xxxxxxxxxxxxxxxx"
const bob = "bob-test-bearer-xxxxxxxxxxxxxxxxxx"
const callback = "https://callbacks.example.com/dot"
const channel = "CTEST1"
const thread = "1796355293.910489"

func testServer(t *testing.T) (*Server, string) {
	t.Helper()
	hash := func(token string) string {
		h := sha256.Sum256([]byte(token))
		return hex.EncodeToString(h[:])
	}
	dir := t.TempDir()
	config := filepath.Join(dir, "config.json")
	cfg := Config{CallbackHosts: []string{"callbacks.example.com"}, Principals: map[string]Principal{
		"alice": {TokenSHA256: hash(alice), Channels: []string{channel}},
		"bob":   {TokenSHA256: hash(bob), Channels: []string{"CBOB1"}},
	}}
	f, err := os.Create(config)
	if err != nil {
		t.Fatal(err)
	}
	if err = json.NewEncoder(f).Encode(cfg); err != nil {
		t.Fatal(err)
	}
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
	s, err := Open(config, filepath.Join(dir, "state.json"), "devel")
	if err != nil {
		t.Fatal(err)
	}
	return s, config
}

func call(t *testing.T, s *Server, token, method string, p any) (*httptest.ResponseRecorder, map[string]json.RawMessage) {
	t.Helper()
	data, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": method, "params": p})
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(string(data)))
	r.Header.Set("Authorization", "Bearer "+token)
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	result := map[string]json.RawMessage{}
	if w.Code == http.StatusOK {
		if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
	}
	return w, result
}

func args(room, url string) map[string]any {
	return map[string]any{"name": eventName, "arguments": filter{room, thread},
		"delivery": delivery{"webhook", url, "whsec_" + base64.StdEncoding.EncodeToString(make([]byte, 32))},
		"cursor":   nil}
}

func TestSubscriptionLifecycle(t *testing.T) {
	s, config := testServer(t)
	now := time.Now().UTC()
	s.now = func() time.Time { return now }
	var messages []string
	var ids []string
	s.post = func(_ context.Context, sub subscription, id string, body, out any) error {
		if out != nil {
			c := body.(map[string]string)
			if c["type"] != "verification" || c["challenge"] == "" || !strings.HasPrefix(id, "verify_") {
				t.Fatal("bad challenge")
			}
			// The callback echoes only the challenge.
			b, _ := json.Marshal(map[string]string{"challenge": c["challenge"]})
			return json.Unmarshal(b, out)
		}
		ids = append(ids, id)
		bodyJSON, _ := json.Marshal(body)
		messages = append(messages, string(bodyJSON))
		return nil
	}
	w, _ := call(t, s, strings.Repeat("x", 32), "events/list", nil)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("status %d", w.Code)
	}
	_, res := call(t, s, alice, "events/list", nil)
	if !strings.Contains(string(res["result"]), eventName) {
		t.Fatalf("discovery: %s", res["result"])
	}
	_, res = call(t, s, alice, "events/subscribe", args("COTHER", callback))
	if res["error"] == nil {
		t.Fatal("unauthorized room accepted")
	}
	_, res = call(t, s, bob, "events/subscribe", args(channel, callback))
	if res["error"] == nil {
		t.Fatal("another principal's channel accepted")
	}
	_, res = call(t, s, alice, "events/subscribe", args(channel, "https://callbacks.example.com.attacker.test/dot"))
	if res["error"] == nil {
		t.Fatal("callback suffix accepted")
	}
	readID := func() string {
		t.Helper()
		_, res := call(t, s, alice, "events/subscribe", args(channel, callback))
		var result struct{ ID string }
		if err := json.Unmarshal(res["result"], &result); err != nil || result.ID == "" {
			t.Fatalf("subscribe: %s", res["error"])
		}
		return result.ID
	}
	id := readID()
	if got := readID(); got != id || len(s.subs) != 1 {
		t.Fatal("refresh duplicated subscription")
	}
	reopened, err := Open(config, s.path, "devel")
	if err != nil || len(reopened.subs) != 1 {
		t.Fatalf("restart: %v", err)
	}
	_, _ = call(t, s, bob, "events/unsubscribe", map[string]any{"name": eventName, "arguments": filter{channel, thread}, "delivery": map[string]string{"mode": "webhook", "url": callback}})
	if len(s.subs) != 1 {
		t.Fatal("cross-user unsubscribe removed subscription")
	}
	now = now.Add(time.Second)
	match := Reply{channel, thread, "1796355428.826999", now}
	s.dispatch(context.Background(), Reply{"COTHER", thread, match.Message, now})
	s.dispatch(context.Background(), Reply{channel, "1796355293.910490", match.Message, now})
	s.dispatch(context.Background(), Reply{channel, thread, match.Message, now.Add(-2 * time.Second)})
	s.dispatch(context.Background(), Reply{channel, thread, match.Message, s.subs[id].Expires})
	s.dispatch(context.Background(), match)
	if len(messages) != 1 || !strings.Contains(messages[0], match.Message) || !strings.Contains(messages[0], ids[0]) {
		t.Fatalf("deliveries %v", messages)
	}
	var event struct{ Data map[string]string }
	if err := json.Unmarshal([]byte(messages[0]), &event); err != nil || len(event.Data) != 3 ||
		event.Data["channel_id"] != channel || event.Data["thread_ts"] != thread || event.Data["message_ts"] != match.Message {
		t.Fatalf("unexpected event metadata: %s; error %v", messages[0], err)
	}
	now = now.Add(time.Hour)
	s.dispatch(context.Background(), match)
	if len(messages) != 1 {
		t.Fatal("expired subscription delivered")
	}
	_ = readID()
	_, _ = call(t, s, alice, "events/unsubscribe", map[string]any{"name": eventName, "arguments": filter{channel, thread}, "delivery": map[string]string{"mode": "webhook", "url": callback}})
	if len(s.subs) != 0 {
		t.Fatal("unsubscribe did not remove subscription")
	}
}

func TestChallengeMustEcho(t *testing.T) {
	s, _ := testServer(t)
	s.post = func(context.Context, subscription, string, any, any) error { return nil }
	_, res := call(t, s, alice, "events/subscribe", args(channel, callback))
	if !strings.Contains(string(res["error"]), "-32015") || len(s.subs) > 0 {
		t.Fatalf("accepted wrong challenge: %v", res)
	}
}

func TestSignature(t *testing.T) {
	h := signedHeaders("event", "sub", []byte("test signing key"), []byte(`{"result":true}`), time.Unix(1700000000, 0))
	if got := h.Get("webhook-signature"); got != "v1,Gk3b4qUD7aA7IkU5b+xzVX9Nj0VMUATO2o9FgFyW/GY=" {
		t.Fatalf("signature %s", got)
	}
	if h.Get("X-MCP-Subscription-Id") != "sub" || h.Get("webhook-id") != "event" {
		t.Fatal(h)
	}
}

func TestPublicAddress(t *testing.T) {
	for _, ip := range []string{"127.0.0.1", "::1", "::ffff:10.0.0.1", "169.254.169.254", "100.100.100.100", "2001:db8::1", "fc00::1"} {
		if publicAddress(netip.MustParseAddr(ip)) {
			t.Fatalf("accepted %s", ip)
		}
	}
	if !publicAddress(netip.MustParseAddr("8.8.8.8")) {
		t.Fatal("public address rejected")
	}
}

func TestCallbackRejectsUnicodeAuthority(t *testing.T) {
	s, _ := testServer(t)
	s.cfg.CallbackHosts = []string{"i.example.com"}
	if s.validCallback("https://İ.example.com/callback") {
		t.Fatal("accepted a hostname whose IDNA authority differs from its lowercase form")
	}
}

func TestOversizeSnapshotPreservesReadableState(t *testing.T) {
	s, config := testServer(t)
	owner := strings.Repeat("a", 1<<14)
	s.cfg.Principals[owner] = s.cfg.Principals["alice"]
	retained := subscription{ID: "kept", Owner: "alice", Filter: filter{channel, thread},
		Delivery: delivery{"webhook", callback, "secret"}, Expires: time.Now().UTC().Add(time.Hour)}
	if err := s.replace(func(next map[string]subscription) error { next[retained.ID] = retained; return nil }); err != nil {
		t.Fatal(err)
	}
	err := s.replace(func(next map[string]subscription) error {
		for i := 0; i < maxSubscriptions-1; i++ {
			id := time.Unix(int64(i), 0).String()
			next[id] = subscription{ID: id, Owner: owner, Filter: filter{channel, thread},
				Delivery: delivery{"webhook", callback, "secret"}, Expires: time.Now().Add(time.Hour)}
		}
		return nil
	})
	if err == nil {
		t.Fatal("saved an unreadable snapshot")
	}
	reopened, err := Open(config, s.path, "devel")
	if err != nil || len(reopened.subs) != 1 || len(s.subs) != 1 ||
		reopened.subs[retained.ID] != retained || s.subs[retained.ID] != retained {
		t.Fatalf("previous state was not preserved: %v", err)
	}
}

func TestRetryDoesNotCrossRegistration(t *testing.T) {
	s, _ := testServer(t)
	now := time.Now().UTC()
	s.now = func() time.Time { return now }
	calls := 0
	s.post = func(_ context.Context, _ subscription, _ string, body, out any) error {
		if out != nil {
			data, _ := json.Marshal(map[string]string{"challenge": body.(map[string]string)["challenge"]})
			return json.Unmarshal(data, out)
		}
		calls++
		_, res := call(t, s, alice, "events/subscribe", args(channel, callback))
		if res["error"] != nil {
			t.Fatalf("renewal: %v", res)
		}
		return errors.New("retry")
	}
	_, res := call(t, s, alice, "events/subscribe", args(channel, callback))
	if res["error"] != nil {
		t.Fatalf("subscribe: %v", res)
	}
	s.dispatch(context.Background(), Reply{channel, thread, "1796355428.826999", now})
	if calls != 1 {
		t.Fatalf("earlier reply retried against replacement registration: %d calls", calls)
	}
	var ids []string
	s.post = func(_ context.Context, _ subscription, id string, _, _ any) error {
		ids = append(ids, id)
		if len(ids) == 1 {
			return errors.New("retry unchanged registration")
		}
		return nil
	}
	s.dispatch(context.Background(), Reply{channel, thread, "1796355428.826999", now})
	if len(ids) != 2 || ids[0] != ids[1] {
		t.Fatalf("unchanged registration did not retry with stable identity: %v", ids)
	}
}

func TestSubscriptionLeaseStartsAfterVerification(t *testing.T) {
	s, _ := testServer(t)
	now := time.Now().UTC()
	s.now = func() time.Time { return now }
	s.post = func(_ context.Context, _ subscription, _ string, body, out any) error {
		now = now.Add(2 * time.Second)
		data, _ := json.Marshal(map[string]string{"challenge": body.(map[string]string)["challenge"]})
		return json.Unmarshal(data, out)
	}
	p := args(channel, callback)
	p["ttlMs"] = 1
	_, res := call(t, s, alice, "events/subscribe", p)
	if res["error"] != nil || len(s.subs) != 1 {
		t.Fatalf("subscribe: %v", res)
	}
	for _, sub := range s.subs {
		if sub.Starts != now || !sub.Expires.After(now) {
			t.Fatal("lease expired during verification")
		}
	}
}

func TestVerificationConcurrencyIsBounded(t *testing.T) {
	s, _ := testServer(t)
	entered, release := make(chan struct{}, 3), make(chan struct{})
	defer close(release)
	s.post = func(context.Context, subscription, string, any, any) error {
		entered <- struct{}{}
		<-release
		return errors.New("offline callback")
	}
	p, _ := json.Marshal(args(channel, callback))
	req := rpcRequest{Method: "events/subscribe", Params: p}
	for range 2 {
		go s.handle(context.Background(), "alice", req)
		select {
		case <-entered:
		case <-time.After(3 * time.Second):
			t.Fatal("challenge did not start")
		}
	}
	done := make(chan int, 1)
	go func() {
		_, code, _ := s.handle(context.Background(), "alice", req)
		done <- code
	}()
	select {
	case code := <-done:
		if code == 0 {
			t.Fatal("accepted excess verification")
		}
	case <-entered:
		t.Fatal("started excess verification")
	case <-time.After(3 * time.Second):
		t.Fatal("excess verification was not rejected")
	}
}

func TestRenewalDoesNotInheritExpiredStart(t *testing.T) {
	s, _ := testServer(t)
	now := time.Now().UTC()
	id := stableID("alice", eventName, channel, thread, callback)
	expires := now.Add(time.Second)
	s.subs[id] = subscription{ID: id, Owner: "alice", Filter: filter{channel, thread},
		Delivery: delivery{"webhook", callback, "old"}, Starts: now, Expires: expires}
	s.post = func(_ context.Context, _ subscription, _ string, body, out any) error {
		reads := 0
		s.now = func() time.Time {
			reads++
			return expires.Add(time.Duration(2*reads-3) * time.Nanosecond)
		}
		data, _ := json.Marshal(map[string]string{"challenge": body.(map[string]string)["challenge"]})
		return json.Unmarshal(data, out)
	}
	_, res := call(t, s, alice, "events/subscribe", args(channel, callback))
	if res["error"] != nil || s.subs[id].Starts.Before(expires) {
		t.Fatalf("renewal inherited an expired start: %v", res)
	}
}

func TestUnsubscribeAbsentWatchDoesNotRewriteState(t *testing.T) {
	s, _ := testServer(t)
	s.path = filepath.Join(t.TempDir(), "missing", "state.json")
	_, res := call(t, s, alice, "events/unsubscribe", map[string]any{"name": eventName,
		"arguments": filter{channel, thread}, "delivery": map[string]string{"mode": "webhook", "url": callback}})
	if res["error"] != nil {
		t.Fatalf("idempotent unsubscribe attempted persistence: %v", res)
	}
}

func TestPosterCancelsOutstandingDNS(t *testing.T) {
	previous := net.DefaultResolver
	entered, release := make(chan context.Context, 1), make(chan struct{})
	defer func() { close(release); net.DefaultResolver = previous }()
	net.DefaultResolver = &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
		select {
		case entered <- ctx:
		default:
		}
		select {
		case <-ctx.Done():
		case <-release:
		}
		return nil, errors.New("offline DNS")
	}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- makePoster()(ctx, subscription{Delivery: delivery{"webhook", "https://callbacks.invalid/test",
			"whsec_" + base64.StdEncoding.EncodeToString(make([]byte, 32))}}, "event", map[string]string{}, nil)
	}()
	var query context.Context
	select {
	case query = <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("DNS lookup did not start")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("poster did not stop")
	}
	select {
	case <-query.Done():
	case <-time.After(time.Second):
		t.Fatal("DNS work outlived cancelled delivery")
	}
}

// TestCallbackRequest pins the signed POST the webhook transport builds:
// the body bytes, the method and URL, the identity headers, and the
// webhook signature (recomputed with the same signing function and the
// request's own timestamp).
func TestCallbackRequest(t *testing.T) {
	key := []byte("0123456789abcdef0123456789abcdef") // 32-byte signing key
	secret := "whsec_" + base64.StdEncoding.EncodeToString(key)
	sub := subscription{
		ID:       "sub-123",
		Owner:    "alice",
		Delivery: delivery{Mode: "webhook", URL: "https://callbacks.example.com/hook", Secret: secret},
	}
	payload := map[string]any{"eventId": "ev-1", "name": "thread.reply"}

	req, err := callbackRequest(context.Background(), sub, "ev-1", payload)
	if err != nil {
		t.Fatalf("callbackRequest: %v", err)
	}

	body, err := io.ReadAll(req.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}

	// The signature is HMAC-SHA256 over id + "." + timestamp + "." + body,
	// keyed by the signing key; the timestamp is taken from the request's
	// own header so the recomputation is exact.
	stamp := req.Header.Get("webhook-timestamp")
	mac := hmac.New(sha256.New, key)
	if _, err := mac.Write([]byte("ev-1." + stamp + ".")); err != nil {
		t.Fatal(err)
	}
	if _, err := mac.Write(body); err != nil {
		t.Fatal(err)
	}
	wantSig := "v1," + base64.StdEncoding.EncodeToString(mac.Sum(nil))
	if got := req.Header.Get("webhook-signature"); got != wantSig {
		t.Errorf("webhook-signature = %q, want %q", got, wantSig)
	}

	// Identity and verification headers.
	if got := req.Header.Get("webhook-id"); got != "ev-1" {
		t.Errorf("webhook-id = %q, want %q", got, "ev-1")
	}
	if got := req.Header.Get("X-MCP-Subscription-Id"); got != "sub-123" {
		t.Errorf("X-MCP-Subscription-Id = %q, want %q", got, "sub-123")
	}
	if got := req.Header.Get("Content-Type"); got != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", got)
	}

	// Body bytes: the marshaled payload (deterministic for a map).
	wantBody, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(body, wantBody) {
		t.Errorf("body = %s, want %s", body, wantBody)
	}

	// Method and URL.
	if req.Method != http.MethodPost {
		t.Errorf("method = %q, want POST", req.Method)
	}
	if got := req.URL.String(); got != "https://callbacks.example.com/hook" {
		t.Errorf("url = %q, want %q", got, "https://callbacks.example.com/hook")
	}
}

// TestOpenRejectsInvalidConfigAndState pins the Open() preflight
// rejections: a config with a shared token hash or an invalid channel,
// and a state file that is not mode-0600 or exceeds the subscription
// cap. The config rejections name the offending principal/channel.
func TestOpenRejectsInvalidConfigAndState(t *testing.T) {
	hash := func(token string) string {
		h := sha256.Sum256([]byte(token))
		return hex.EncodeToString(h[:])
	}
	validCfg := func() Config {
		return Config{
			CallbackHosts: []string{"callbacks.example.com"},
			Principals: map[string]Principal{
				"alice": {TokenSHA256: hash(alice), Channels: []string{"CA1"}},
			},
		}
	}
	writeConfig := func(t *testing.T, cfg Config) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), "config.json")
		f, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.NewEncoder(f).Encode(cfg); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		return path
	}

	t.Run("two principals sharing one token hash", func(t *testing.T) {
		cfg := validCfg()
		cfg.Principals["bob"] = Principal{TokenSHA256: hash(alice), Channels: []string{"CB1"}}
		_, err := Open(writeConfig(t, cfg), filepath.Join(t.TempDir(), "state.json"), "devel")
		if err == nil {
			t.Fatal("Open succeeded, want an error")
		}
		if !strings.Contains(err.Error(), "alice") && !strings.Contains(err.Error(), "bob") {
			t.Errorf("error %q does not name a principal", err)
		}
	})

	t.Run("invalid channel id in the ACL", func(t *testing.T) {
		cfg := validCfg()
		cfg.Principals["alice"] = Principal{TokenSHA256: hash(alice), Channels: []string{"general"}}
		_, err := Open(writeConfig(t, cfg), filepath.Join(t.TempDir(), "state.json"), "devel")
		if err == nil {
			t.Fatal("Open succeeded, want an error")
		}
		if !strings.Contains(err.Error(), "alice") || !strings.Contains(err.Error(), "general") {
			t.Errorf("error %q does not name the principal and channel", err)
		}
	})

	t.Run("state file with mode 0644", func(t *testing.T) {
		state := filepath.Join(t.TempDir(), "state.json")
		if err := os.WriteFile(state, []byte(`{}`), 0o644); err != nil {
			t.Fatal(err)
		}
		_, err := Open(writeConfig(t, validCfg()), state, "devel")
		if err == nil {
			t.Fatal("Open succeeded, want an error")
		}
	})

	t.Run("state file with more than maxSubscriptions entries", func(t *testing.T) {
		state := filepath.Join(t.TempDir(), "state.json")
		subs := make(map[string]subscription, maxSubscriptions+1)
		for i := 0; i < maxSubscriptions+1; i++ {
			id := fmt.Sprintf("sub-%d", i)
			subs[id] = subscription{ID: id, Owner: "alice"}
		}
		data, err := json.Marshal(subs)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(state, data, 0o600); err != nil {
			t.Fatal(err)
		}
		_, err = Open(writeConfig(t, validCfg()), state, "devel")
		if err == nil {
			t.Fatal("Open succeeded, want an error")
		}
	})
}
