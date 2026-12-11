// Package apron provides the built-in Apron transport.
package apron

import (
	"fmt"

	"github.com/sdougbrown/cli-contract"
	"github.com/sdougbrown/whinny/internal/apronlink"
	"github.com/sdougbrown/whinny/internal/providerimage"
	"github.com/sdougbrown/whinny/internal/transport"
)

const DefaultURL = transport.DefaultApronURL

func New() transport.Provider {
	return transport.Provider{
		Open:    apronlink.OpenTransport,
		ToolEnv: []string{"WHINNY_URL", "WHINNY_TOKEN", "APRON_URL", "APRON_TOKEN"},
		OperatorFlags: []clicontract.Flag{
			{Name: "url", Kind: clicontract.String, Usage: "apron endpoint (default $WHINNY_URL, $APRON_URL, " + DefaultURL + ")"},
			{Name: "token", Kind: clicontract.String, Usage: "apron auth token (default $WHINNY_TOKEN, $APRON_TOKEN)"},
		},
		Resolve: func(in transport.Inputs) (transport.Settings, error) {
			first := func(values ...string) string {
				for _, value := range values {
					if value != "" {
						return value
					}
				}
				return ""
			}
			url := first(in.Flag("url"), in.Env("WHINNY_URL"), in.Env("APRON_URL"), DefaultURL)
			token := first(in.Flag("token"), in.Env("WHINNY_TOKEN"), in.Env("APRON_TOKEN"))
			if token == "" {
				return transport.Settings{}, &transport.InputError{Message: "no apron token: set WHINNY_TOKEN (or APRON_TOKEN) or pass --token"}
			}
			return transport.Settings{URL: url, Token: token, Listen: in.Listen}, nil
		},
		Images: func(s transport.Settings) (transport.ImageFetcher, error) {
			f, err := providerimage.Apron(s.URL)
			if err != nil {
				return nil, fmt.Errorf("daemon: derive apron origin: %w", err)
			}
			return f, nil
		},
	}
}
