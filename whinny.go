// Package whinny composes a chat CLI and wake daemon with linked transports.
package whinny

import (
	"context"
	"fmt"
	"io"
	"maps"
	"os"

	"github.com/sdougbrown/cli-contract"
	"github.com/sdougbrown/whinny/internal/cli"
	"github.com/sdougbrown/whinny/internal/daemon"
	"github.com/sdougbrown/whinny/internal/store"
	"github.com/sdougbrown/whinny/transport"
)

type Envelope = daemon.Envelope
type FeedRecord = daemon.FeedRecord
type FeedImage = daemon.FeedImage

// Config selects the transports linked into one binary.
type Config struct {
	Name             string
	Version          string
	DefaultTransport string
	Transports       map[string]transport.Provider
	Env              func(string) string
}

// App is the composed CLI and daemon.
type App struct{ deps cli.Deps }

// New checks the transport set without dialing any provider.
func New(cfg Config) (*App, error) {
	if cfg.DefaultTransport == "" {
		switch len(cfg.Transports) {
		case 0:
			return nil, fmt.Errorf("at least one transport is required")
		case 1:
			for name := range cfg.Transports {
				cfg.DefaultTransport = name
			}
		default:
			return nil, fmt.Errorf("set DefaultTransport when linking multiple transports")
		}
	}
	if cfg.Transports[cfg.DefaultTransport].Open == nil {
		return nil, fmt.Errorf("default transport %q is not linked into this binary", cfg.DefaultTransport)
	}
	providers := maps.Clone(cfg.Transports)
	for name, provider := range providers {
		if name == "" || provider.Open == nil {
			return nil, fmt.Errorf("invalid transport %q: name and opener required", name)
		}
		provider.ToolEnv = append([]string(nil), provider.ToolEnv...)
		provider.OperatorFlags = append([]clicontract.Flag(nil), provider.OperatorFlags...)
		providers[name] = provider
	}
	env := cfg.Env
	if env == nil {
		env = os.Getenv
	}
	deps := cli.Deps{Name: cfg.Name, Version: cfg.Version, Env: env, Providers: providers, DefaultTransport: cfg.DefaultTransport,
		OpenStore: func() (*store.Store, error) { return cli.OpenStore(env) },
	}
	if err := cli.ValidateComposition(deps); err != nil {
		return nil, err
	}
	return &App{deps: deps}, nil
}

// Run runs one invocation of the composed CLI.
func (a *App) Run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	d := a.deps
	d.Stdin = stdin
	return cli.Run(cli.App(d), args, stdout, stderr)
}

// RunDaemon runs the wake daemon using the same settings as the daemon command.
// Flags use long command flag names without the leading dashes.
func (a *App) RunDaemon(ctx context.Context, flags map[string]string, stdout io.Writer) error {
	return cli.DaemonHandler(a.deps)(ctx, clicontract.Invocation{Flags: flags}, stdout)
}
