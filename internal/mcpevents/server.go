// Package mcpevents implements the webhook transport for Whinny thread watches.
package mcpevents

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"
)

const eventName = "thread.reply"
const maxSubscriptions = 256

var slackRoom = regexp.MustCompile(`^C[A-Z0-9]{2,31}$`)
var slackTS = regexp.MustCompile(`^[0-9]{10}\.[0-9]{6}$`)

type Principal struct {
	TokenSHA256 string   `json:"token_sha256"`
	Channels    []string `json:"channels"`
}

type Config struct {
	CallbackHosts []string             `json:"callback_hosts"`
	Principals    map[string]Principal `json:"principals"`
}

type filter struct {
	Channel string `json:"channel_id"`
	Thread  string `json:"thread_ts"`
}
type delivery struct {
	Mode   string `json:"mode"`
	URL    string `json:"url"`
	Secret string `json:"secret"`
}
type subscription struct {
	ID         string
	Generation string
	Owner      string
	Filter     filter
	Delivery   delivery
	Starts     time.Time
	Expires    time.Time
}

// Reply is deliberately metadata only. Subscribers use their own Slack
// connection to read a reply; Whinny does not relay message bodies or files.
type Reply struct {
	Channel string    `json:"channel_id"`
	Thread  string    `json:"thread_ts"`
	Message string    `json:"message_ts"`
	Time    time.Time `json:"-"`
}

// Server serves one Slack workspace, with explicit per-principal channel ACLs.
type Server struct {
	cfg               Config
	path              string
	version           string
	now               func() time.Time
	post              func(context.Context, subscription, string, any, any) error
	queue             chan Reply
	mu                sync.Mutex
	subs              map[string]subscription
	verifying         map[string]int
	verificationCount int
}

func Open(configPath, statePath, version string) (*Server, error) {
	f, err := os.Open(configPath)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var cfg Config
	if err := decode(io.LimitReader(f, 1<<20), &cfg); err != nil {
		return nil, err
	}
	if len(cfg.CallbackHosts) == 0 || len(cfg.Principals) == 0 {
		return nil, errors.New("MCP requires callback hosts and principal ACLs")
	}
	digests := map[string]bool{}
	for owner, p := range cfg.Principals {
		hash, err := hex.DecodeString(p.TokenSHA256)
		if owner == "" || err != nil || len(hash) != sha256.Size || digests[string(hash)] || len(p.Channels) == 0 {
			return nil, fmt.Errorf("MCP principal %s: requires a unique SHA-256 token hash and channel ACL", owner)
		}
		digests[string(hash)] = true
		for _, c := range p.Channels {
			if !slackRoom.MatchString(c) {
				return nil, fmt.Errorf("MCP principal %s: invalid Slack channel %q in ACL", owner, c)
			}
		}
	}
	s := &Server{cfg: cfg, path: statePath, version: version, now: time.Now, queue: make(chan Reply, 128), subs: map[string]subscription{}}
	s.post = makePoster()
	if info, err := os.Lstat(statePath); err == nil {
		if !info.Mode().IsRegular() || info.Mode().Perm() != 0600 {
			return nil, errors.New("MCP state must be a regular mode-0600 file")
		}
		f, err := os.Open(statePath)
		if err != nil {
			return nil, err
		}
		defer f.Close()
		if err := decode(io.LimitReader(f, 2<<20), &s.subs); err != nil {
			return nil, err
		}
		if s.subs == nil || len(s.subs) > maxSubscriptions {
			return nil, errors.New("invalid MCP subscription state")
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	return s, nil
}

func decode(r io.Reader, v any) error {
	d := json.NewDecoder(r)
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		return err
	}
	if d.Decode(new(any)) != io.EOF {
		return errors.New("expected one JSON value")
	}
	return nil
}

// replace is copy-on-write so failed persistence cannot change the active list.
// The operator runs one server per state file.
func (s *Server) replace(change func(map[string]subscription) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	next := map[string]subscription{}
	for id, sub := range s.subs {
		if s.now().Before(sub.Expires) && s.allowed(sub.Owner, sub.Filter.Channel) && s.validCallback(sub.Delivery.URL) {
			next[id] = sub
		}
	}
	if err := change(next); err != nil {
		return err
	}
	if maps.Equal(next, s.subs) {
		return nil
	}
	data, err := json.Marshal(next)
	if err != nil || len(data) > 2<<20 {
		return errors.New("MCP subscription state exceeds readable size")
	}
	f, err := os.CreateTemp(filepath.Dir(s.path), ".whinny-mcp-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err := os.Rename(f.Name(), s.path); err != nil {
		return err
	}
	s.subs = next
	return nil
}

func stableID(parts ...string) string {
	body, _ := json.Marshal(parts)
	h := sha256.Sum256(body)
	return hex.EncodeToString(h[:])
}

func (s *Server) allowed(owner, channel string) bool {
	return slices.Contains(s.cfg.Principals[owner].Channels, channel)
}

// Observe stays off the network in the daemon's record loop.
func (s *Server) Observe(e Reply) {
	if !slackRoom.MatchString(e.Channel) || !slackTS.MatchString(e.Thread) || !slackTS.MatchString(e.Message) || e.Thread == e.Message {
		return
	}
	select {
	case s.queue <- e:
	default:
		log.Print("MCP Events: reply queue full; event dropped")
	}
}

func (s *Server) Run(ctx context.Context) {
	tick := time.NewTicker(time.Minute)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			s.mu.Lock()
			expired := false
			for _, sub := range s.subs {
				if !s.now().Before(sub.Expires) {
					expired = true
					break
				}
			}
			s.mu.Unlock()
			if expired {
				if err := s.replace(func(map[string]subscription) error { return nil }); err != nil {
					log.Printf("MCP Events: could not prune state: %v", err)
				}
			}
		case e := <-s.queue:
			s.dispatch(ctx, e)
		}
	}
}

func (s *Server) dispatch(ctx context.Context, e Reply) {
	s.mu.Lock()
	var pending []subscription
	for _, sub := range s.subs {
		if sub.Filter == (filter{e.Channel, e.Thread}) && !e.Time.Before(sub.Starts) && e.Time.Before(sub.Expires) &&
			s.now().Before(sub.Expires) && s.allowed(sub.Owner, e.Channel) && s.validCallback(sub.Delivery.URL) {
			pending = append(pending, sub)
		}
	}
	s.mu.Unlock()
	id := stableID(eventName, e.Channel, e.Thread, e.Message)
	body := map[string]any{"eventId": id, "name": eventName, "timestamp": e.Time.UTC(), "data": e, "cursor": nil}
	for _, expected := range pending {
		for attempt := 0; attempt < 2; attempt++ {
			s.mu.Lock()
			sub, ok := s.subs[expected.ID]
			s.mu.Unlock()
			if ctx.Err() != nil || !ok || sub != expected || e.Time.Before(sub.Starts) || !e.Time.Before(sub.Expires) || !s.now().Before(sub.Expires) {
				break
			}
			err := s.post(ctx, sub, id, body, nil)
			if err == nil {
				break
			}
			if attempt == 1 {
				log.Printf("MCP Events: delivery to %s failed: %v", sub.Delivery.URL, err)
				break
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
		}
	}
}

type rpcRequest struct {
	Version string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/mcp" {
		http.NotFound(w, r)
		return
	}
	// Streamable HTTP clients may include Origin. No cross-origin browser calls.
	if r.Header.Get("Origin") != "" {
		http.Error(w, "Origin not allowed", http.StatusForbidden)
		return
	}
	got, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	owner := ""
	if ok && len(got) >= 32 && len(got) <= 512 {
		hash := sha256.Sum256([]byte(got))
		for name, p := range s.cfg.Principals {
			key, _ := hex.DecodeString(p.TokenSHA256)
			if same(key, hash[:]) {
				owner = name
			}
		}
	}
	if owner == "" {
		w.Header().Set("WWW-Authenticate", "Bearer")
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	var req rpcRequest
	if decode(http.MaxBytesReader(w, r.Body, 64<<10), &req) != nil || req.Version != "2.0" || req.Method == "" {
		rpc(w, json.RawMessage("null"), nil, -32600, "Invalid request")
		return
	}
	if req.ID == nil {
		w.WriteHeader(http.StatusAccepted)
		return
	}
	result, code, msg := s.handle(r.Context(), owner, req)
	rpc(w, req.ID, result, code, msg)
}

func rpc(w http.ResponseWriter, id json.RawMessage, result any, code int, message string) {
	w.Header().Set("Content-Type", "application/json")
	out := map[string]any{"jsonrpc": "2.0", "id": id}
	if code == 0 {
		out["result"] = result
	} else {
		out["error"] = map[string]any{"code": code, "message": message}
	}
	_ = json.NewEncoder(w).Encode(out)
}

func schema(names ...string) map[string]any {
	properties := map[string]any{}
	for _, name := range names {
		properties[name] = map[string]string{"type": "string"}
	}
	return map[string]any{"type": "object", "properties": properties, "required": names, "additionalProperties": false}
}

func randomID() string {
	b := make([]byte, 32)
	rand.Read(b)
	return base64.RawURLEncoding.EncodeToString(b)
}

func (s *Server) handle(ctx context.Context, owner string, req rpcRequest) (any, int, string) {
	switch req.Method {
	case "initialize":
		return map[string]any{"protocolVersion": "2025-03-26", "capabilities": map[string]any{"events": map[string]any{}}, "serverInfo": map[string]string{"name": "whinny", "version": s.version}}, 0, ""
	case "ping":
		return map[string]any{}, 0, ""
	case "events/list":
		return map[string]any{"events": []any{map[string]any{
			"name": eventName, "description": "A reply in a specified Slack thread. Payload contains message identifiers only.",
			"delivery": []string{"webhook"}, "inputSchema": schema("channel_id", "thread_ts"),
			"payloadSchema": schema("channel_id", "thread_ts", "message_ts"),
		}}}, 0, ""
	case "events/subscribe":
		var p struct {
			Name      string          `json:"name"`
			Arguments filter          `json:"arguments"`
			Delivery  delivery        `json:"delivery"`
			Cursor    json.RawMessage `json:"cursor"`
			TTLMS     *int64          `json:"ttlMs"`
		}
		if decode(strings.NewReader(string(req.Params)), &p) != nil || p.Name != eventName ||
			!slackRoom.MatchString(p.Arguments.Channel) || !slackTS.MatchString(p.Arguments.Thread) ||
			(p.Cursor != nil && string(p.Cursor) != "null") || p.Delivery.Mode != "webhook" ||
			!s.validCallback(p.Delivery.URL) || !s.allowed(owner, p.Arguments.Channel) {
			return nil, -32602, "Invalid or unauthorized subscription"
		}
		if _, err := signingKey(p.Delivery.Secret); err != nil {
			return nil, -32602, "Invalid webhook secret"
		}
		s.mu.Lock()
		if s.verificationCount >= 8 || s.verifying[owner] >= 2 {
			s.mu.Unlock()
			return nil, -32603, "Callback verification busy"
		}
		if s.verifying == nil {
			s.verifying = map[string]int{}
		}
		s.verifying[owner]++
		s.verificationCount++
		s.mu.Unlock()
		defer func() {
			s.mu.Lock()
			s.verifying[owner]--
			s.verificationCount--
			s.mu.Unlock()
		}()
		ttl := time.Hour
		if p.TTLMS != nil {
			if *p.TTLMS <= 0 {
				return nil, -32602, "Invalid subscription lifetime"
			}
			ttl = time.Duration(min(*p.TTLMS, int64(ttl/time.Millisecond))) * time.Millisecond
		}
		now := s.now().UTC()
		sub := subscription{ID: stableID(owner, p.Name, p.Arguments.Channel, p.Arguments.Thread, p.Delivery.URL),
			Owner: owner, Generation: randomID(), Filter: p.Arguments, Delivery: p.Delivery, Starts: now, Expires: now.Add(ttl)}
		challenge := randomID()
		var echo struct {
			Challenge string `json:"challenge"`
		}
		if err := s.post(ctx, sub, "verify_"+randomID(), map[string]string{"type": "verification", "challenge": challenge}, &echo); err != nil || !same([]byte(challenge), []byte(echo.Challenge)) {
			return nil, -32015, "Callback verification failed"
		}
		if err := s.replace(func(next map[string]subscription) error {
			sub.Starts = s.now().UTC()
			sub.Expires = sub.Starts.Add(ttl)
			if old, ok := next[sub.ID]; ok {
				if sub.Starts.Before(old.Expires) {
					sub.Starts = old.Starts
				}
			} else if len(next) >= maxSubscriptions {
				return errors.New("subscription limit")
			}
			next[sub.ID] = sub
			return nil
		}); err != nil {
			return nil, -32603, "Could not save subscription"
		}
		return map[string]any{"id": sub.ID, "refreshBefore": sub.Expires, "cursor": nil, "truncated": false}, 0, ""
	case "events/unsubscribe":
		var p struct {
			Name      string `json:"name"`
			Arguments filter `json:"arguments"`
			Delivery  struct {
				Mode string `json:"mode"`
				URL  string `json:"url"`
			} `json:"delivery"`
		}
		if decode(strings.NewReader(string(req.Params)), &p) != nil || p.Name != eventName ||
			!slackRoom.MatchString(p.Arguments.Channel) || !slackTS.MatchString(p.Arguments.Thread) ||
			p.Delivery.Mode != "webhook" || !s.validCallback(p.Delivery.URL) {
			return nil, -32602, "Invalid subscription"
		}
		id := stableID(owner, p.Name, p.Arguments.Channel, p.Arguments.Thread, p.Delivery.URL)
		if err := s.replace(func(next map[string]subscription) error {
			delete(next, id)
			return nil
		}); err != nil {
			return nil, -32603, "Could not update subscriptions"
		}
		return map[string]any{}, 0, ""
	default:
		return nil, -32601, "Method not found"
	}
}
