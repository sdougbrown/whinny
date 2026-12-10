package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/sdougbrown/cli-contract"
	"github.com/sdougbrown/whinny/internal/transport"
	"github.com/sdougbrown/whinny/transport/apron"
	"github.com/sdougbrown/whinny/transport/slack"
)

func TestAppValidates(t *testing.T) {
	if err := clicontract.Validate(App(Deps{})); err != nil {
		t.Fatalf("Validate: %v", err)
	}
}

func TestSchemaDocument(t *testing.T) {
	doc, err := App(Deps{}).SchemaDocument()
	if err != nil {
		t.Fatalf("SchemaDocument: %v", err)
	}
	b, err := json.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got := m["schema"]; got != "cli-contract/cli-schema/v1" {
		t.Fatalf("schema id = %v, want cli-contract/cli-schema/v1", got)
	}
	commands, ok := m["commands"].(map[string]any)
	if !ok {
		t.Fatalf("commands = %T, want an object", m["commands"])
	}
	for _, name := range []string{"post", "history", "rooms", "watch", "quiet", "resume", "schema", "manifest", "version"} {
		if _, ok := commands[name]; !ok {
			t.Fatalf("commands missing %q", name)
		}
	}
	watch, ok := commands["watch"].(map[string]any)
	if !ok {
		t.Fatalf("watch = %T, want an object", commands["watch"])
	}
	subs, ok := watch["subcommands"].(map[string]any)
	if !ok {
		t.Fatalf("watch subcommands = %T, want an object", watch["subcommands"])
	}
	for _, name := range []string{"add", "cancel", "list"} {
		if _, ok := subs[name]; !ok {
			t.Fatalf("watch subcommands missing %q", name)
		}
	}
}

func TestCustomIdentityManifest(t *testing.T) {
	app := App(Deps{Name: "pony", Version: "1.2.3"})
	var out, stderr bytes.Buffer
	if code := Run(app, []string{"manifest"}, &out, &stderr); code != 0 {
		t.Fatalf("manifest exit = %d, stderr = %s", code, &stderr)
	}
	var manifest struct {
		Tools map[string]struct {
			Command []string `json:"command"`
		} `json:"tools"`
	}
	if err := json.Unmarshal(out.Bytes(), &manifest); err != nil {
		t.Fatal(err)
	}
	tool, ok := manifest.Tools["pony-version"]
	if !ok || len(tool.Command) == 0 || tool.Command[0] != "pony" {
		t.Fatalf("custom tool = %+v, present = %v", tool, ok)
	}
	out.Reset()
	if code := Run(app, []string{"version"}, &out, &stderr); code != 0 || out.String() != "pony 1.2.3\n" {
		t.Fatalf("version exit = %d, output = %q, stderr = %s", code, out.String(), &stderr)
	}
}

func TestManifest(t *testing.T) {
	var out bytes.Buffer
	for _, cmd := range App(Deps{Providers: map[string]transport.Provider{"apron": apron.New(), "slack": slack.New()}}).Commands {
		if cmd.Name == "manifest" {
			if err := cmd.Raw(context.Background(), clicontract.Invocation{}, &out); err != nil {
				t.Fatalf("manifest: %v", err)
			}
		}
	}
	var m map[string]any
	if err := json.Unmarshal(out.Bytes(), &m); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	tools, ok := m["tools"].(map[string]any)
	if !ok || len(tools) == 0 {
		t.Fatalf("tools = %v, want a non-empty object", m["tools"])
	}
	for _, name := range []string{
		"whinny-post", "whinny-history", "whinny-rooms",
		"whinny-watch-add", "whinny-watch-cancel", "whinny-watch-list",
		"whinny-quiet", "whinny-resume", "whinny-version",
	} {
		if _, ok := tools[name]; !ok {
			t.Fatalf("tools missing %q", name)
		}
	}
	for name, value := range tools {
		tool := value.(map[string]any)
		env, _ := tool["env"].(map[string]any)
		for _, key := range []string{"WHINNY_TRANSPORT", "WHINNY_DB", "WHINNY_URL", "WHINNY_TOKEN", "APRON_URL", "APRON_TOKEN", "SLACK_BOT_TOKEN", "WHINNY_RATE_PER_MINUTE"} {
			if env[key] != "env?:"+key {
				t.Errorf("%s env %s = %v", name, key, env[key])
			}
		}
	}
}

func TestStockOperatorFlags(t *testing.T) {
	app := App(Deps{Providers: map[string]transport.Provider{"apron": apron.New(), "slack": slack.New()}})
	for _, args := range [][]string{{"--url", "ws://example", "--token", "secret", "version"}, {"version", "--url", "ws://example", "--token", "secret"}} {
		var out, stderr bytes.Buffer
		if code := Run(app, args, &out, &stderr); code != 0 {
			t.Errorf("%v: exit %d: %s", args, code, &stderr)
		}
	}
	var out, stderr bytes.Buffer
	if code := Run(app, []string{"manifest"}, &out, &stderr); code != 0 {
		t.Fatalf("manifest exit %d: %s", code, &stderr)
	}
	var manifest struct {
		Tools map[string]struct {
			InputSchema struct {
				Properties map[string]json.RawMessage `json:"properties"`
			} `json:"inputSchema"`
			Bindings []struct {
				Flag string `json:"flag"`
			} `json:"bindings"`
		} `json:"tools"`
	}
	if err := json.Unmarshal(out.Bytes(), &manifest); err != nil {
		t.Fatal(err)
	}
	for name, tool := range manifest.Tools {
		for _, flag := range []string{"url", "token"} {
			if _, ok := tool.InputSchema.Properties[flag]; ok {
				t.Errorf("%s exposes %s", name, flag)
			}
			for _, binding := range tool.Bindings {
				if binding.Flag == "--"+flag {
					t.Errorf("%s binds %s", name, flag)
				}
			}
		}
	}
}

func TestCustomProviderManifestEnv(t *testing.T) {
	app := App(Deps{Providers: map[string]transport.Provider{"custom": {ToolEnv: []string{"CUSTOM_TOKEN", "CUSTOM_URL"}}}, Env: func(string) string { return "host-secret" }})
	var out, stderr bytes.Buffer
	if code := Run(app, []string{"manifest"}, &out, &stderr); code != 0 {
		t.Fatalf("manifest exit = %d: %s", code, &stderr)
	}
	var m struct {
		Tools map[string]struct {
			Env         map[string]string `json:"env"`
			InputSchema struct {
				Properties map[string]json.RawMessage `json:"properties"`
			} `json:"inputSchema"`
		} `json:"tools"`
	}
	if err := json.Unmarshal(out.Bytes(), &m); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"WHINNY_TRANSPORT": "env?:WHINNY_TRANSPORT", "WHINNY_DB": "env?:WHINNY_DB", "WHINNY_RATE_PER_MINUTE": "env?:WHINNY_RATE_PER_MINUTE", "CUSTOM_TOKEN": "env?:CUSTOM_TOKEN", "CUSTOM_URL": "env?:CUSTOM_URL"}
	for name, tool := range m.Tools {
		if !reflect.DeepEqual(tool.Env, want) {
			t.Errorf("%s env = %v, want %v", name, tool.Env, want)
		}
		for _, flag := range []string{"url", "token"} {
			if _, ok := tool.InputSchema.Properties[flag]; ok {
				t.Errorf("%s exposes %s", name, flag)
			}
		}
	}
	if bytes.Contains(out.Bytes(), []byte("host-secret")) {
		t.Fatal("manifest contains host value")
	}
	for _, args := range [][]string{{"--token", "secret", "version"}, {"version", "--token", "secret"}} {
		if code := Run(app, args, &out, &stderr); code == 0 {
			t.Errorf("custom binary accepted %v", args)
		}
	}
}

func TestSharedManifestBindsWatchCallback(t *testing.T) {
	app := App(Deps{})
	for _, shared := range []bool{false, true, false} {
		var out bytes.Buffer
		for _, cmd := range app.Commands {
			if cmd.Name == "manifest" {
				inv := clicontract.Invocation{Bools: map[string]bool{"shared": shared}}
				if err := cmd.Raw(context.Background(), inv, &out); err != nil {
					t.Fatal(err)
				}
			}
		}
		var manifest struct {
			Tools map[string]struct {
				InputSchema struct{ Properties map[string]json.RawMessage }
				Bindings    []struct{ Property, Flag string }
			}
		}
		if err := json.Unmarshal(out.Bytes(), &manifest); err != nil {
			t.Fatal(err)
		}
		tool := manifest.Tools["whinny-watch-add"]
		if _, ok := tool.InputSchema.Properties["room"]; !ok {
			t.Fatal("watch-add lost its room input")
		}
		for _, name := range []string{"owner", "on-fire"} {
			_, inSchema := tool.InputSchema.Properties[name]
			bound := false
			for _, binding := range tool.Bindings {
				bound = bound || binding.Property == name && binding.Flag == "--"+name
			}
			if inSchema != shared || bound != shared {
				t.Errorf("shared=%v: %s in schema=%v, argv-bound=%v", shared, name, inSchema, bound)
			}
		}
	}
}

// envDeps builds Deps over a fixed environment (no apron or slack
// credentials unless the map names them).
func envDeps(vals map[string]string) Deps {
	return Deps{Env: func(k string) string { return vals[k] }, Providers: map[string]transport.Provider{"slack": slack.New()}}
}

// TestConnectSlackMissingToken: the slack transport without a bot token
// is a usage error, before any apron credential is demanded.
func TestConnectSlackMissingToken(t *testing.T) {
	d := envDeps(map[string]string{"WHINNY_TRANSPORT": "slack"})
	_, _, err := d.connect(context.Background(), clicontract.Invocation{})
	if err == nil {
		t.Fatalf("connect: want a missing token error, got nil")
	}
	if e, ok := err.(*Error); !ok || e.Class != ClassUsage {
		t.Fatalf("err = %v, want a usage-class error", err)
	}
}

// TestConnectSlackWithoutApronCreds: the slack transport with a bot
// token connects without apron credentials (no url, no token).
func TestConnectSlackWithoutApronCreds(t *testing.T) {
	d := envDeps(map[string]string{
		"WHINNY_TRANSPORT": "slack",
		"SLACK_BOT_TOKEN":  "xoxb-test",
	})
	c, owned, err := d.connect(context.Background(), clicontract.Invocation{})
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	if c == nil || !owned {
		t.Fatalf("connect = (%v, %v), want an owned client", c, owned)
	}
	c.Close()
}

// TestConnectUnknownTransport: a transport value that is neither apron
// nor slack is a usage error.
func TestConnectUnknownTransport(t *testing.T) {
	d := envDeps(map[string]string{"WHINNY_TRANSPORT": "carrier-pigeon"})
	_, _, err := d.connect(context.Background(), clicontract.Invocation{})
	if err == nil {
		t.Fatalf("connect: want an unknown transport error, got nil")
	}
	if e, ok := err.(*Error); !ok || e.Class != ClassUsage {
		t.Fatalf("err = %v, want a usage-class error", err)
	}
}
