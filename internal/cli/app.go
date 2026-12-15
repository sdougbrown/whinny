// Package cli builds the whinny command surface: the clicontract app,
// the command handlers, the room-resolution ladder, and config
// resolution. Handlers take a narrow RoomClient and store dependencies,
// so tests fake the apron connection without a network.
package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"time"

	"github.com/sdougbrown/cli-contract"
	"github.com/sdougbrown/whinny/internal/daemon"
	"github.com/sdougbrown/whinny/internal/store"
	"github.com/sdougbrown/whinny/internal/transport"
)

// Name is the CLI name.
const Name = "whinny"

// Version is the CLI version; release builds set it via -ldflags.
var Version = "devel"

// Deps carries the runtime dependencies the handlers use.
type Deps struct {
	// Name and Version override the built-in CLI identity when non-empty.
	Name             string
	Version          string
	Providers        map[string]transport.Provider
	DefaultTransport string
	// Client is a pre-connected room client (tests); when nil, the
	// handler opens the selected provider.
	Client RoomClient
	// Store is a pre-opened state store (tests); when nil, the handler
	// opens one through OpenStore.
	Store     *store.Store
	OpenStore func() (*store.Store, error)
	// Env looks up environment variables; nil uses os.LookupEnv.
	Env func(string) string
	// Now is the wall clock for guard evaluation; nil uses time.Now.
	Now func() time.Time
	// Stdin is read for `post -`; nil reads os.Stdin.
	Stdin io.Reader
	// RunDaemon is the daemon entry point the daemon command calls;
	// nil uses daemon.Run (tests stub it).
	RunDaemon func(ctx context.Context, cfg daemon.Config, deps daemon.Deps) error
}

func (d Deps) env() func(string) string {
	if d.Env != nil {
		return d.Env
	}
	return func(k string) string { v, _ := os.LookupEnv(k); return v }
}

func (d Deps) now() time.Time {
	if d.Now != nil {
		return d.Now()
	}
	return time.Now()
}

// connect returns the room client the handler uses and whether the
// handler owns it (and must Close it). The transport resolves from
// $WHINNY_TRANSPORT (default apron): the slack transport builds a
// SlackClient over the Web API from $SLACK_BOT_TOKEN and never demands
// apron credentials; the apron transport keeps the existing dial.
func (d Deps) connect(ctx context.Context, inv clicontract.Invocation) (RoomClient, bool, error) {
	if d.Client != nil {
		return d.Client, false, nil
	}
	provider, name, err := d.selectTransport(d.env()("WHINNY_TRANSPORT"))
	if err != nil {
		return nil, false, err
	}
	settings, err := d.transportSettings(provider, inv, false)
	if err != nil {
		return nil, false, err
	}
	client, err := provider.Open(ctx, settings)
	if err != nil {
		if usage := transportUsageError(err, ""); usage != nil {
			return nil, false, usage
		}
		endpoint := settings.URL
		if endpoint == "" {
			endpoint = name
		}
		return nil, false, OperationalErrorf("connect to %s: %v", endpoint, err)
	}
	return client, true, nil
}

func (d Deps) selectTransport(name string) (transport.Provider, string, error) {
	if name == "" {
		name = d.DefaultTransport
	}
	p, ok := d.Providers[name]
	if !ok || p.Open == nil {
		return transport.Provider{}, name, UsageErrorf("transport %q is not linked into this binary", name)
	}
	return p, name, nil
}

func (d Deps) transportSettings(p transport.Provider, inv clicontract.Invocation, listen bool) (transport.Settings, error) {
	var out transport.Settings
	if p.Resolve != nil {
		var err error
		out, err = p.Resolve(transport.Inputs{Env: d.env(), Flag: func(key string) string { return inv.Flags[key] }, Listen: listen})
		if err != nil {
			return transport.Settings{}, UsageErrorf("%s", err)
		}
	}
	out.Listen = listen
	return out, nil
}

// storeOwned returns the state store the handler uses and whether the
// handler owns it (and must Close it).
func (d Deps) storeOwned() (*store.Store, bool, error) {
	if d.Store != nil {
		return d.Store, false, nil
	}
	if d.OpenStore == nil {
		return nil, false, OperationalErrorf("no state store configured")
	}
	st, err := d.OpenStore()
	if err != nil {
		return nil, false, err
	}
	return st, true, nil
}

func (d Deps) version() string {
	if d.Version == "" {
		return Version
	}
	return d.Version
}

// App builds the declared whinny CLI.
func App(d Deps) *clicontract.App {
	if d.Name == "" {
		d.Name = Name
	}
	var self *clicontract.App
	self = &clicontract.App{
		Name:        d.Name,
		Version:     d.version(),
		RootShort:   "connect agents to chat rooms",
		ErrorPrefix: d.Name,
		// The daemon command installs its own SIGINT/SIGTERM wiring so it
		// can exit 0 on shutdown; the library stays out of the way for
		// every command.
		HandlerOwnedSignals: true,
		Commands: []*clicontract.Command{
			{
				Name:        "post",
				Short:       "post a message to a room",
				Positionals: []clicontract.Positional{{Name: "text", Required: true}},
				Flags: []clicontract.Flag{
					{Name: "room", Kind: clicontract.String, Required: true, Usage: "target room id or title"},
					{Name: "reply-to", Kind: clicontract.String, Usage: "message_id this post replies to"},
					{Name: "thread-of", Kind: clicontract.String, Usage: "message_id to thread: create a thread and post the first reply anchored to it"},
					{Name: "json", Kind: clicontract.Bool, Usage: "print the result as JSON"},
				},
				Output: clicontract.Output{Mode: clicontract.OutputRaw, SuccessExitCodes: []int{0}},
				Handle: PostHandler(d),
			},
			{
				Name:  "history",
				Short: "read recent room messages; on Slack, set thread to a wake's thread_id or a message_id with reply_count to read the conversation before replying",
				Flags: []clicontract.Flag{
					{Name: "room", Kind: clicontract.String, Required: true, Usage: "room id or title"},
					{Name: "thread", Kind: clicontract.String, Usage: "Slack: read the root and replies using a wake's thread_id or a root message_id from history"},
					{Name: "limit", Kind: clicontract.Int, Default: DefaultHistoryLimit, Usage: fmt.Sprintf("maximum messages to return (default %d); Slack threads keep the root and newest replies", DefaultHistoryLimit)},
					{Name: "before", Kind: clicontract.String, Usage: "only messages older than this message_id; use next_before for earlier Slack replies"},
					{Name: "since", Kind: clicontract.String, Usage: "message_id cursor: only messages strictly newer than it"},
					{Name: "json", Kind: clicontract.Bool, Usage: "print the messages as a JSON array"},
				},
				Output: clicontract.Output{Mode: clicontract.OutputRaw, SuccessExitCodes: []int{0}},
				Handle: HistoryHandler(d),
			},
			{
				Name:  "rooms",
				Short: "list joined and not-joined rooms; on Apron, set parent to a room ID to find threads, then read each thread with history --room <room_id>",
				Flags: []clicontract.Flag{
					{Name: "parent", Kind: clicontract.String, Usage: "Apron: list visible threads under this parent room ID"},
					{Name: "json", Kind: clicontract.Bool, Usage: "print the rooms as JSON"},
				},
				Output: clicontract.Output{Mode: clicontract.OutputRaw, SuccessExitCodes: []int{0}},
				Handle: RoomsHandler(d),
			},
			{
				Name:        "reactions",
				Short:       "set the bot's reaction set on a message, or list what the server offers",
				Positionals: []clicontract.Positional{{Name: "emoji", Variadic: true}},
				Flags: []clicontract.Flag{
					{Name: "room", Kind: clicontract.String, Usage: "room id or title the message is in (required to set)"},
					{Name: "message", Kind: clicontract.String, Usage: "message_id to react to (required to set)"},
					{Name: "list", Kind: clicontract.Bool, Usage: "report reaction support and list emoji"},
					{Name: "find", Kind: clicontract.String, Usage: "show up to 20 emoji whose names contain this substring (requires --list)"},
					{Name: "json", Kind: clicontract.Bool, Usage: "print the result as JSON"},
				},
				Output: clicontract.Output{Mode: clicontract.OutputRaw, SuccessExitCodes: []int{0}},
				Handle: d.ReactionsHandler,
			},
			{
				Name:  "watch",
				Short: "manage wake watches",
				Subcommands: []*clicontract.Command{
					{
						Name:  "add",
						Short: "add a wake watch",
						Flags: []clicontract.Flag{
							{Name: "room", Kind: clicontract.String, Required: true, Usage: "room id or title"},
							{Name: "from", Kind: clicontract.String, Usage: "only messages from this user_id"},
							{Name: "pattern", Kind: clicontract.String, Usage: "regex to match in message text or embeds"},
							{Name: "thread", Kind: clicontract.String, Usage: "message_id of the thread root to watch"},
							{Name: "reply-to", Kind: clicontract.String, Usage: "message_id to watch for a reply to"},
							{Name: "note", Kind: clicontract.String, Usage: "note carried by the wake decision"},
							{Name: "once", Kind: clicontract.Bool, Usage: "watch fires once (default)"},
							{Name: "persistent", Kind: clicontract.Bool, Usage: "watch stays until it expires or is cancelled"},
							{Name: "ttl", Kind: clicontract.Duration, Default: 24 * time.Hour, Usage: "watch time to live (default 24h, cap 168h)"},
							{Name: "owner", Kind: clicontract.String, Usage: "transient identity the watch belongs to (shared mode); requires --on-fire"},
							{Name: "on-fire", Kind: clicontract.String, Usage: "delivery command the watch's hits fire (shared mode); requires --owner"},
						},
						Output: clicontract.Output{Mode: clicontract.OutputRaw, SuccessExitCodes: []int{0}},
						Handle: AddWatchHandler(d),
					},
					{
						Name:        "cancel",
						Short:       "cancel a wake watch by id",
						Positionals: []clicontract.Positional{{Name: "id", Required: true}},
						Output:      clicontract.Output{Mode: clicontract.OutputRaw, SuccessExitCodes: []int{0}},
						Handle:      CancelWatchHandler(d),
					},
					{
						Name:  "list",
						Short: "list wake watches",
						Flags: []clicontract.Flag{
							{Name: "json", Kind: clicontract.Bool, Usage: "print the watches as JSON"},
						},
						Output: clicontract.Output{Mode: clicontract.OutputRaw, SuccessExitCodes: []int{0}},
						Handle: ListWatchesHandler(d),
					},
				},
			},
			{
				Name:  "quiet",
				Short: "gate the bot's sends for a duration",
				Long: "Set the send-path quiet gate: posts are refused until the quiet period ends. " +
					"--for sets the duration (default 8h); --for 0 is indefinite (a large sentinel). " +
					"Records keep flowing; quiet only gates sends. Use `whinny resume` to clear.",
				Flags: []clicontract.Flag{
					{Name: "for", Kind: clicontract.Duration, Default: DefaultQuietDuration, Usage: fmt.Sprintf("quiet duration (default %dh; 0 = indefinite)", int(DefaultQuietDuration.Hours()))},
				},
				Output: clicontract.Output{Mode: clicontract.OutputRaw, SuccessExitCodes: []int{0}},
				Handle: QuietHandler(d),
			},
			{
				Name:   "resume",
				Short:  "clear the send-path quiet gate",
				Output: clicontract.Output{Mode: clicontract.OutputRaw, SuccessExitCodes: []int{0}},
				Handle: ResumeHandler(d),
			},
			{
				Name:   "breaker-clear",
				Short:  "clear the send-path breaker latch and failure counter",
				Output: clicontract.Output{Mode: clicontract.OutputRaw, SuccessExitCodes: []int{0}},
				Handle: BreakerClearHandler(d),
			},
			{
				Name:  "daemon",
				Short: "run the wake daemon (long-running)",
				Long: "Hold the room transport connection, evaluate the wake policy over " +
					"inbound messages, and deliver wake envelopes through the " +
					"configured backend. Modes: resident (full policy, durable " +
					"wake queue) or shared (watch hits only, fire-and-forget). " +
					"Backends: exec and resume spawn --exec-cmd with the envelope " +
					"on stdin; socket POSTs JSON to --socket-url; feed writes " +
					"JSON lines to stdout (the poo feed contract). " +
					"SIGINT/SIGTERM shut the daemon down cleanly; the process " +
					"exits 0.",
				Flags: []clicontract.Flag{
					{Name: "transport", Kind: clicontract.String, Usage: "apron or slack (default apron; slack needs $SLACK_BOT_TOKEN and $SLACK_APP_TOKEN; $WHINNY_TRANSPORT)"},
					{Name: "mode", Kind: clicontract.String, Usage: "resident or shared (default resident; $WHINNY_DAEMON_MODE)"},
					{Name: "deliver", Kind: clicontract.String, Usage: "exec, resume, socket, or feed (default exec; $WHINNY_DAEMON_DELIVER)"},
					{Name: "exec-cmd", Kind: clicontract.String, Usage: "command exec/resume spawns per wake; envelope on stdin (shell-split)"},
					{Name: "socket-url", Kind: clicontract.String, Usage: "POST endpoint for the socket backend"},
					{Name: "config", Kind: clicontract.String, Usage: "daemon config JSON (default $WHINNY_CONFIG, ~/.config/whinny/daemon.json; non-secret parts)"},
				},
				Output: clicontract.Output{Mode: clicontract.OutputRaw, SuccessExitCodes: []int{0}},
				Raw:    DaemonHandler(d),
			},
			{
				Name:  "schema",
				Short: "print this tool's schema document",
				Raw: func(ctx context.Context, inv clicontract.Invocation, stdout io.Writer) error {
					doc, err := self.SchemaDocument()
					if err != nil {
						return err
					}
					enc := json.NewEncoder(stdout)
					enc.SetIndent("", "  ")
					return enc.Encode(doc)
				},
				Output: clicontract.Output{Mode: clicontract.OutputRaw, SuccessExitCodes: []int{0}},
			},
			{
				Name:  "manifest",
				Short: "print this tool's cli-registry manifest",
				Flags: []clicontract.Flag{
					{Name: "shared", Kind: clicontract.Bool, Usage: "expose watch callback registration for trusted shared-mode callers"},
				},
				Raw: func(ctx context.Context, inv clicontract.Invocation, stdout io.Writer) error {
					return writeManifest(stdout, self, d.Providers, inv.Bools["shared"])
				},
				Output: clicontract.Output{Mode: clicontract.OutputRaw, SuccessExitCodes: []int{0}},
			},
			{
				Name:  "version",
				Short: "print the whinny name and version",
				Raw: func(ctx context.Context, inv clicontract.Invocation, stdout io.Writer) error {
					fmt.Fprintf(stdout, "%s %s\n", self.Name, self.Version)
					return nil
				},
				Output: clicontract.Output{Mode: clicontract.OutputRaw, SuccessExitCodes: []int{0}},
			},
		},
	}
	for _, name := range slices.Sorted(maps.Keys(d.Providers)) {
		self.CommonFlags = append(self.CommonFlags, d.Providers[name].OperatorFlags...)
	}
	return self
}

func ValidateComposition(d Deps) error {
	app := App(d)
	err := clicontract.Validate(app)
	if err == nil {
		return nil
	}
	flags := app.CommonFlags
	app.CommonFlags = nil
	if baseErr := clicontract.Validate(app); baseErr != nil {
		return baseErr
	}
	// Replay the merge in order to identify which provider introduced the error.
	count := 0
	for _, name := range slices.Sorted(maps.Keys(d.Providers)) {
		count += len(d.Providers[name].OperatorFlags)
		app.CommonFlags = flags[:count]
		if flagErr := clicontract.Validate(app); flagErr != nil {
			return fmt.Errorf("transport %q operator flags: %w", name, flagErr)
		}
	}
	return err
}
