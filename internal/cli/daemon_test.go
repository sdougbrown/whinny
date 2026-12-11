package cli

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sdougbrown/cli-contract"
	"github.com/sdougbrown/whinny/internal/daemon"
	"github.com/sdougbrown/whinny/internal/mcpevents"
	"github.com/sdougbrown/whinny/internal/store"
	"github.com/sdougbrown/whinny/internal/transport"
	"github.com/sdougbrown/whinny/transport/apron"
	"github.com/sdougbrown/whinny/transport/slack"
	"github.com/sdougbrown/whinny/wake"
)

func testInvocation(flags map[string]string) clicontract.Invocation {
	return clicontract.Invocation{Command: "daemon", Flags: flags}
}

func ResolveDaemonConfig(inv clicontract.Invocation, env func(string) string) (daemon.Config, error) {
	d := Deps{Env: env, DefaultTransport: "apron", Providers: map[string]transport.Provider{"apron": apron.New(), "slack": slack.New()}}
	return resolveDaemonConfig(inv, env, func(cfg *daemon.Config) error {
		p, name, err := d.selectTransport(cfg.Transport)
		if err != nil {
			return err
		}
		cfg.Transport = name
		_, err = d.transportSettings(p, inv, true)
		return err
	})
}

func TestResolveDaemonConfig(t *testing.T) {
	env := func(k string) string {
		switch k {
		case "WHINNY_TOKEN":
			return "tok"
		case "WHINNY_URL":
			return "ws://apron.test/ws"
		default:
			return ""
		}
	}

	t.Run("file supplies the non-secret parts", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "daemon.json")
		os.WriteFile(path, []byte(`{
			"agent": "squire",
			"owner": "Uowner",
			"mode": "shared",
			"deliver": "socket",
			"socket_url": "http://127.0.0.1:9/post",
			"peers": {"u1": {"name": "Doug", "is_bot": false}, "u2": {"name": "umpire", "is_bot": true}},
			"self": {"user_id": "u9", "name": "squire", "aliases": ["sq"]},
			"ambient": {"endpoint": "http://classify.test", "threshold": 0.7, "min_spacing": "5m", "max_per_hour": 3}
		}`), 0o644)
		cfg, err := ResolveDaemonConfig(testInvocation(map[string]string{"config": path}), env)
		if err != nil {
			t.Fatalf("ResolveDaemonConfig: %v", err)
		}
		if cfg.Agent != "squire" || cfg.Owner != "Uowner" || cfg.Mode != "shared" || cfg.Deliver != "socket" || cfg.SocketURL != "http://127.0.0.1:9/post" {
			t.Errorf("config = %+v", cfg)
		}
		if cfg.Self.UserID != "u9" || cfg.Self.Name != "squire" || strings.Join(cfg.Self.Aliases, ",") != "sq" {
			t.Errorf("self = %+v", cfg.Self)
		}
		if cfg.Peers["u2"].IsBot != true || cfg.Peers["u1"].IsBot != false {
			t.Errorf("peers = %+v", cfg.Peers)
		}
		if cfg.Ambient.Endpoint != "http://classify.test" || cfg.Ambient.Threshold != 0.7 ||
			cfg.Ambient.MinSpacing != 5*60*1e9 || cfg.Ambient.MaxPerHour != 3 {
			t.Errorf("ambient = %+v", cfg.Ambient)
		}
		if cfg.DBPath == "" {
			t.Error("DBPath not resolved")
		}
	})

	t.Run("flags override the file", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "daemon.json")
		os.WriteFile(path, []byte(`{"mode": "shared", "deliver": "exec", "exec_cmd": ["old"], "self": {"user_id": "u9"}}`), 0o644)
		inv := testInvocation(map[string]string{
			"config": path, "mode": "resident", "deliver": "exec",
			"exec-cmd": `opencode run --flag "two words"`, "socket-url": "http://x",
		})
		cfg, err := ResolveDaemonConfig(inv, env)
		if err != nil {
			t.Fatalf("ResolveDaemonConfig: %v", err)
		}
		if cfg.Mode != "resident" {
			t.Errorf("mode = %q, want resident (flag wins)", cfg.Mode)
		}
		if strings.Join(cfg.ExecCmd, "|") != "opencode|run|--flag|two words" {
			t.Errorf("exec cmd = %q", cfg.ExecCmd)
		}
	})

	t.Run("env overrides the file for mode and deliver", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "daemon.json")
		os.WriteFile(path, []byte(`{"mode": "resident", "self": {"user_id": "u9"}}`), 0o644)
		e := func(k string) string {
			if k == "WHINNY_DAEMON_MODE" {
				return "shared"
			}
			if k == "WHINNY_TOKEN" {
				return "tok"
			}
			if k == "WHINNY_DAEMON_DELIVER" {
				return "feed"
			}
			return ""
		}
		cfg, err := ResolveDaemonConfig(testInvocation(map[string]string{"config": path}), e)
		if err != nil {
			t.Fatalf("ResolveDaemonConfig: %v", err)
		}
		if cfg.Mode != "shared" {
			t.Errorf("mode = %q, want shared (env wins)", cfg.Mode)
		}
		if cfg.Deliver != "feed" {
			t.Errorf("deliver = %q, want feed (env wins)", cfg.Deliver)
		}
	})

	t.Run("defaults when the file sets only self", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "daemon.json")
		os.WriteFile(path, []byte(`{"self": {"user_id": "u9"}}`), 0o644)
		cfg, err := ResolveDaemonConfig(testInvocation(map[string]string{"config": path, "exec-cmd": "run-wake"}), env)
		if err != nil {
			t.Fatalf("ResolveDaemonConfig: %v", err)
		}
		if cfg.Agent != "resident" || cfg.Mode != "resident" || cfg.Deliver != "exec" {
			t.Errorf("config = %+v, want resident defaults", cfg)
		}
		if strings.Join(cfg.ExecCmd, "|") != "run-wake" {
			t.Errorf("exec cmd = %q", cfg.ExecCmd)
		}
	})

	t.Run("explicit missing config is a usage error", func(t *testing.T) {
		_, err := ResolveDaemonConfig(testInvocation(map[string]string{"config": "/nonexistent/daemon.json"}), env)
		if !isUsageErr(err) {
			t.Errorf("err = %v, want usage error", err)
		}
	})

	t.Run("invalid mode is a usage error", func(t *testing.T) {
		_, err := ResolveDaemonConfig(testInvocation(map[string]string{"mode": "bogus"}), env)
		if !isUsageErr(err) {
			t.Errorf("err = %v, want usage error", err)
		}
	})

	t.Run("exec deliver without a command is a usage error", func(t *testing.T) {
		_, err := ResolveDaemonConfig(testInvocation(map[string]string{"deliver": "exec"}), env)
		if !isUsageErr(err) {
			t.Errorf("err = %v, want usage error", err)
		}
	})

	t.Run("socket deliver without a URL is a usage error", func(t *testing.T) {
		_, err := ResolveDaemonConfig(testInvocation(map[string]string{"deliver": "socket"}), env)
		if !isUsageErr(err) {
			t.Errorf("err = %v, want usage error", err)
		}
	})

	t.Run("slack-only env resolves without apron credentials", func(t *testing.T) {
		slackEnv := func(k string) string {
			switch k {
			case "SLACK_BOT_TOKEN":
				return "xoxb-1"
			case "SLACK_APP_TOKEN":
				return "xapp-1"
			default:
				return ""
			}
		}
		cfg, err := ResolveDaemonConfig(testInvocation(map[string]string{"transport": "slack", "deliver": "feed"}), slackEnv)
		if err != nil {
			t.Fatalf("ResolveDaemonConfig: %v", err)
		}
		if cfg.Transport != daemon.TransportSlack {
			t.Errorf("transport = %q, want slack", cfg.Transport)
		}
	})

	t.Run("slack transport from env resolves without apron credentials", func(t *testing.T) {
		slackEnv := func(k string) string {
			switch k {
			case "WHINNY_TRANSPORT":
				return "slack"
			case "SLACK_BOT_TOKEN":
				return "xoxb-1"
			case "SLACK_APP_TOKEN":
				return "xapp-1"
			default:
				return ""
			}
		}
		cfg, err := ResolveDaemonConfig(testInvocation(map[string]string{"deliver": "feed"}), slackEnv)
		if err != nil {
			t.Fatalf("ResolveDaemonConfig: %v", err)
		}
		if cfg.Transport != daemon.TransportSlack {
			t.Errorf("transport = %q, want slack (env wins)", cfg.Transport)
		}
	})

	t.Run("apron default still requires the token", func(t *testing.T) {
		noToken := func(string) string { return "" }
		_, err := ResolveDaemonConfig(testInvocation(map[string]string{"exec-cmd": "true"}), noToken)
		if err == nil || !isUsageErr(err) {
			t.Errorf("err = %v, want the no-token usage error", err)
		}
	})

	t.Run("slack transport missing a token is a usage error", func(t *testing.T) {
		slackEnv := func(k string) string {
			if k == "SLACK_BOT_TOKEN" {
				return "xoxb-1"
			}
			return ""
		}
		_, err := ResolveDaemonConfig(testInvocation(map[string]string{"transport": "slack", "deliver": "feed"}), slackEnv)
		if !isUsageErr(err) {
			t.Errorf("err = %v, want usage error", err)
		}
	})
}

// TestResolveDaemonConfigModeDeliverPrecedence pins the mode/deliver
// precedence: a flag beats the config file, and env beats the config
// file when no flag is set.
func TestResolveDaemonConfigModeDeliverPrecedence(t *testing.T) {
	env := func(k string) string {
		switch k {
		case "WHINNY_TOKEN":
			return "tok"
		case "WHINNY_URL":
			return "ws://apron.test/ws"
		default:
			return ""
		}
	}

	t.Run("flag beats the file for mode", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "daemon.json")
		os.WriteFile(path, []byte(`{"mode": "shared", "exec_cmd": ["x"], "self": {"user_id": "u9"}}`), 0o644)
		cfg, err := ResolveDaemonConfig(testInvocation(map[string]string{"config": path, "mode": "resident"}), env)
		if err != nil {
			t.Fatalf("ResolveDaemonConfig: %v", err)
		}
		if cfg.Mode != "resident" {
			t.Errorf("mode = %q, want resident (flag wins)", cfg.Mode)
		}
	})

	t.Run("env beats the file for deliver with no flag", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "daemon.json")
		os.WriteFile(path, []byte(`{"deliver": "exec", "exec_cmd": ["old"], "self": {"user_id": "u9"}}`), 0o644)
		e := func(k string) string {
			if k == "WHINNY_DAEMON_DELIVER" {
				return "feed"
			}
			return env(k)
		}
		cfg, err := ResolveDaemonConfig(testInvocation(map[string]string{"config": path}), e)
		if err != nil {
			t.Fatalf("ResolveDaemonConfig: %v", err)
		}
		if cfg.Deliver != "feed" {
			t.Errorf("deliver = %q, want feed (env wins)", cfg.Deliver)
		}
	})
}

// isUsageErr reports whether err is a caller error: a parse failure or
// a usage-class cli.Error.
func isUsageErr(err error) bool {
	if _, ok := err.(*clicontract.UsageError); ok {
		return true
	}
	if e, ok := err.(*Error); ok {
		return e.Class == ClassUsage
	}
	return false
}

func TestDaemonCommandDeclared(t *testing.T) {
	app := App(Deps{})
	var cmd *clicontract.Command
	for _, c := range app.Commands {
		if c.Name == "daemon" {
			cmd = c
			break
		}
	}
	if cmd == nil {
		t.Fatal("no daemon command declared")
	}
	flags := map[string]bool{}
	for _, f := range cmd.Flags {
		flags[f.Name] = true
	}
	for _, want := range []string{"mode", "deliver", "exec-cmd", "socket-url", "config"} {
		if !flags[want] {
			t.Errorf("daemon command missing flag %q", want)
		}
	}
	if cmd.Output.Mode != clicontract.OutputRaw {
		t.Errorf("daemon output mode = %q, want raw", cmd.Output.Mode)
	}
	if err := clicontract.Validate(app); err != nil {
		t.Errorf("Validate: %v", err)
	}
}

func TestDaemonHandlerWiring(t *testing.T) {
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "state.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	cfgPath := filepath.Join(dir, "daemon.json")
	os.WriteFile(cfgPath, []byte(`{"self": {"user_id": "u9"}}`), 0o644)

	var gotCfg daemon.Config
	var gotDeps daemon.Deps
	ran := false
	d := Deps{
		Store: st, DefaultTransport: "apron", Providers: map[string]transport.Provider{"apron": apron.New()},
		Env: func(k string) string {
			if k == "WHINNY_TOKEN" {
				return "tok"
			}
			return ""
		},
		RunDaemon: func(_ context.Context, cfg daemon.Config, deps daemon.Deps) error {
			ran = true
			gotCfg, gotDeps = cfg, deps
			return nil
		},
	}
	handler := DaemonHandler(d)
	var out bytes.Buffer
	inv := testInvocation(map[string]string{"config": cfgPath, "mode": "shared", "deliver": "feed", "url": "ws://flag.example/ws", "token": "flag-token"})
	if err := handler(context.Background(), inv, &out); err != nil {
		t.Fatalf("daemon handler: %v", err)
	}
	if !ran {
		t.Fatal("RunDaemon not called")
	}
	if gotCfg.Mode != "shared" || gotCfg.Deliver != "feed" {
		t.Errorf("cfg = %+v", gotCfg)
	}
	if gotDeps.Store != st {
		t.Errorf("deps store not wired")
	}
	if gotDeps.Settings.URL != "ws://flag.example/ws" || gotDeps.Settings.Token != "flag-token" || !gotDeps.Settings.Listen {
		t.Errorf("settings = %+v", gotDeps.Settings)
	}
	if gotDeps.Deliver == nil {
		t.Error("deps deliverer not wired")
	}
}

func TestDaemonMCPEventsEndpoint(t *testing.T) {
	const stockVersion = "1.2.3-test"
	previousVersion := Version
	t.Cleanup(func() { Version = previousVersion })
	Version = stockVersion
	t.Run("stock version", func(t *testing.T) { testDaemonMCPEventsEndpoint(t, "", stockVersion) })
	t.Run("embedded version", func(t *testing.T) { testDaemonMCPEventsEndpoint(t, "2.3.4-embedded", "2.3.4-embedded") })
}

func testDaemonMCPEventsEndpoint(t *testing.T, override, wantVersion string) {
	t.Helper()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	const token = "mcp-cli-test-token-xxxxxxxxxxxxxxxx"
	hash := sha256.Sum256([]byte(token))
	config := filepath.Join(dir, "mcp.json")
	data := `{"callback_hosts":["callbacks.example.com"],"principals":{"tester":{"token_sha256":"` + hex.EncodeToString(hash[:]) + `","channels":["CTEST1"]}}}`
	if err := os.WriteFile(config, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	env := map[string]string{
		"SLACK_BOT_TOKEN": "xoxb-test", "SLACK_APP_TOKEN": "xapp-test",
		"WHINNY_MCP_CONFIG": config, "WHINNY_MCP_STATE": filepath.Join(dir, "subscriptions.json"),
		"WHINNY_MCP_LISTEN": addr,
	}
	client := &http.Client{Timeout: 3 * time.Second}
	d := Deps{Version: override, Store: st, Env: func(k string) string { return env[k] }, DefaultTransport: "apron", Providers: map[string]transport.Provider{"slack": slack.New()},
		RunDaemon: func(ctx context.Context, cfg daemon.Config, deps daemon.Deps) error {
			if cfg.Transport != daemon.TransportSlack || deps.ObserveReply == nil {
				t.Fatal("Slack reply observer was not wired")
			}
			if deps.Settings.BotToken != "xoxb-test" || deps.Settings.AppToken != "xapp-test" || !deps.Settings.Listen || deps.Settings.URL != "" || deps.Settings.Token != "" {
				t.Errorf("settings = %+v", deps.Settings)
			}
			for _, tc := range []struct {
				token, origin, method string
				status                int
			}{
				{"invalid", "", "events/list", http.StatusUnauthorized},
				{token, "https://example.com", "events/list", http.StatusForbidden},
				{token, "", "events/list", http.StatusOK},
				{token, "", "initialize", http.StatusOK},
			} {
				req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+addr+"/mcp",
					strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"`+tc.method+`"}`))
				if err != nil {
					t.Fatal(err)
				}
				req.Header.Set("Authorization", "Bearer "+tc.token)
				req.Header.Set("Origin", tc.origin)
				res, err := client.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				body, err := io.ReadAll(res.Body)
				res.Body.Close()
				if err != nil || res.StatusCode != tc.status {
					t.Fatalf("endpoint status %d, want %d; read error %v", res.StatusCode, tc.status, err)
				}
				if tc.status == http.StatusOK {
					var rpc struct {
						Result struct {
							Events     []struct{ Name string }
							ServerInfo struct{ Version string }
						}
					}
					if err := json.Unmarshal(body, &rpc); err != nil {
						t.Fatalf("%s response: %s; error %v", tc.method, body, err)
					}
					switch tc.method {
					case "events/list":
						if len(rpc.Result.Events) != 1 || rpc.Result.Events[0].Name != "thread.reply" {
							t.Fatalf("discovery response: %s", body)
						}
					case "initialize":
						if rpc.Result.ServerInfo.Version != wantVersion {
							t.Fatalf("server version = %q, want %q", rpc.Result.ServerInfo.Version, wantVersion)
						}
					}
				}
			}
			return nil
		},
	}
	inv := testInvocation(map[string]string{"transport": "slack", "mode": "shared", "deliver": "feed"})
	if err := DaemonHandler(d)(context.Background(), inv, io.Discard); err != nil {
		t.Fatal(err)
	}
	if res, err := client.Post("http://"+addr+"/mcp", "application/json", strings.NewReader(`{}`)); err == nil {
		res.Body.Close()
		t.Fatal("MCP listener stayed open after daemon exit")
	}
}

// TestObservedReply pins the link-event-to-reply mapping the daemon's
// ObserveReply closure delegates to: a valid Slack ts maps to the reply
// the bridge observes, and an empty or unparseable message id does not.
func TestObservedReply(t *testing.T) {
	t.Run("a real reply maps to the observed reply", func(t *testing.T) {
		ev := daemon.LinkEvent{
			RoomID: "C1",
			Cursor: 1700000000000400,
			Msg: wake.Msg{
				MessageID: "1700000000.000400",
				ReplyTo:   "1700000000.000050",
			},
		}
		got, ok := observedReply(ev)
		if !ok {
			t.Fatal("ok = false, want true")
		}
		want := mcpevents.Reply{
			Channel: "C1",
			Thread:  "1700000000.000050",
			Message: "1700000000.000400",
			Time:    time.Unix(1700000000, 400000),
		}
		if got.Channel != want.Channel || got.Thread != want.Thread || got.Message != want.Message {
			t.Errorf("reply = %+v, want %+v", got, want)
		}
		if !got.Time.Equal(want.Time) {
			t.Errorf("time = %v, want %v", got.Time, want.Time)
		}
	})

	t.Run("an empty message id is not a reply", func(t *testing.T) {
		_, ok := observedReply(daemon.LinkEvent{Msg: wake.Msg{MessageID: ""}})
		if ok {
			t.Error("ok = true, want false for an empty message id")
		}
	})

	t.Run("an unparseable message id is not a reply", func(t *testing.T) {
		_, ok := observedReply(daemon.LinkEvent{Msg: wake.Msg{MessageID: "not-a-ts"}})
		if ok {
			t.Error("ok = true, want false for an unparseable message id")
		}
	})
}

// TestDaemonMCPGuardsAreUsageErrors pins the WHINNY_MCP_* preflight
// guards: each misconfiguration is a usage error, and the daemon never
// runs (RunDaemon is not reached).
func TestDaemonMCPGuardsAreUsageErrors(t *testing.T) {
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	cfgPath := filepath.Join(dir, "daemon.json")
	if err := os.WriteFile(cfgPath, []byte(`{"self": {"user_id": "u9"}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	base := map[string]string{
		"WHINNY_TOKEN": "tok", "WHINNY_URL": "ws://apron.test/ws",
		"SLACK_BOT_TOKEN": "xoxb-test", "SLACK_APP_TOKEN": "xapp-test",
		"WHINNY_MCP_CONFIG": filepath.Join(dir, "mcp.json"), // non-empty; the guards return before it is read
		"WHINNY_MCP_STATE":  filepath.Join(dir, "subscriptions.json"),
	}
	envWith := func(kv ...string) map[string]string {
		m := map[string]string{}
		for k, v := range base {
			m[k] = v
		}
		for i := 0; i+1 < len(kv); i += 2 {
			m[kv[i]] = kv[i+1]
		}
		return m
	}
	for _, tc := range []struct {
		name  string
		flags map[string]string
		env   map[string]string
	}{
		{
			name:  "MCP config with a non-Slack transport",
			flags: map[string]string{"config": cfgPath, "deliver": "feed"}, // transport defaults to apron
			env:   envWith(),
		},
		{
			name:  "MCP config without a state file",
			flags: map[string]string{"config": cfgPath, "transport": "slack", "deliver": "feed"},
			env:   envWith("WHINNY_MCP_STATE", ""),
		},
		{
			name:  "non-loopback MCP listen",
			flags: map[string]string{"config": cfgPath, "transport": "slack", "deliver": "feed"},
			env:   envWith("WHINNY_MCP_LISTEN", "0.0.0.0:9049"),
		},
		{
			name:  "MCP listen hostname is not a loopback IP",
			flags: map[string]string{"config": cfgPath, "transport": "slack", "deliver": "feed"},
			env:   envWith("WHINNY_MCP_LISTEN", "localhost:9049"),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var ran bool
			d := Deps{
				Store: st,
				Env:   func(k string) string { return tc.env[k] },
				RunDaemon: func(context.Context, daemon.Config, daemon.Deps) error {
					ran = true
					return nil
				},
			}
			err := DaemonHandler(d)(context.Background(), testInvocation(tc.flags), io.Discard)
			if !isUsageErr(err) {
				t.Fatalf("err = %v, want a usage error", err)
			}
			if ran {
				t.Error("RunDaemon was called despite a usage error")
			}
		})
	}
}
