// Command whinny connects agents to chat rooms.
package main

import (
	"fmt"
	"os"

	"github.com/sdougbrown/whinny"
	"github.com/sdougbrown/whinny/transport"
	"github.com/sdougbrown/whinny/transport/apron"
	"github.com/sdougbrown/whinny/transport/slack"
)

func main() {
	app, err := whinny.New(whinny.Config{DefaultTransport: "apron", Transports: map[string]transport.Provider{
		"apron": apron.New(),
		"slack": slack.New(),
	}})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	os.Exit(app.Run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}
