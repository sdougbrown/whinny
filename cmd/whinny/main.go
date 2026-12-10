// Command whinny connects agents to chat rooms.
package main

import (
	"context"
	"os"

	"github.com/sdougbrown/whinny/internal/apronws"
	"github.com/sdougbrown/whinny/internal/cli"
	"github.com/sdougbrown/whinny/internal/store"
)

func main() {
	os.Exit(cli.Run(cli.App(deps()), os.Args[1:], os.Stdout, os.Stderr))
}

func deps() cli.Deps {
	env := func(k string) string { v, _ := os.LookupEnv(k); return v }
	return cli.Deps{
		Connect: func(ctx context.Context, cfg cli.Config) (cli.RoomClient, error) {
			client, err := apronws.Connect(ctx, apronws.Options{URL: cfg.URL, Token: cfg.Token})
			if err != nil {
				return nil, err
			}
			return apronws.RoomClient{Client: client}, nil
		},
		OpenStore: func() (*store.Store, error) {
			return cli.OpenStore(env)
		},
		Env:   env,
		Stdin: os.Stdin,
	}
}
