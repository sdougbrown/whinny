// Package slack provides the built-in Slack transport.
package slack

import "github.com/sdougbrown/whinny/internal/providerimage"
import "github.com/sdougbrown/whinny/internal/slacklink"
import "github.com/sdougbrown/whinny/internal/transport"

func New() transport.Provider {
	return transport.Provider{
		Open:    slacklink.OpenTransport,
		ToolEnv: []string{"SLACK_BOT_TOKEN"},
		Resolve: func(in transport.Inputs) (transport.Settings, error) {
			s := transport.Settings{BotToken: in.Env("SLACK_BOT_TOKEN"), Listen: in.Listen}
			if in.Listen {
				s.AppToken = in.Env("SLACK_APP_TOKEN")
				if s.BotToken == "" || s.AppToken == "" {
					return transport.Settings{}, &transport.InputError{Message: `daemon: transport "slack" needs both SLACK_BOT_TOKEN and SLACK_APP_TOKEN`}
				}
			} else if s.BotToken == "" {
				return transport.Settings{}, &transport.InputError{Message: "slack transport: set SLACK_BOT_TOKEN"}
			}
			return s, nil
		},
		Images: func(s transport.Settings) (transport.ImageFetcher, error) {
			return providerimage.Slack(s.BotToken), nil
		},
	}
}
