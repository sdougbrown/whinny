package slacklink

import (
	"context"
	"fmt"

	"github.com/sdougbrown/whinny/internal/slack"
	"github.com/sdougbrown/whinny/internal/slack/slackws"
	"github.com/sdougbrown/whinny/internal/transport"
)

type provider struct {
	*SlackClient
	*slackLink
}

func (p *provider) Close() {
	if p.ws != nil {
		p.ws.Close()
	}
}

func OpenTransport(ctx context.Context, settings transport.Settings) (transport.Transport, error) {
	var opts []slack.ClientOption
	if settings.SlackBaseURL != "" {
		opts = append(opts, slack.WithBaseURL(settings.SlackBaseURL))
	}
	api := slack.NewClient(settings.BotToken, opts...)
	var ws *slackws.Client
	if settings.Listen {
		var err error
		ws, err = slackws.Connect(ctx, slackws.Options{AppToken: settings.AppToken, BaseURL: settings.SlackBaseURL})
		if err != nil {
			return nil, err
		}
	}
	link := New(api, ws)
	if settings.Listen {
		if err := link.Identify(ctx); err != nil {
			ws.Close()
			return nil, err
		}
	}
	return &provider{SlackClient: NewSlackClient(api, func(format string, args ...any) error {
		return &transport.InputError{Message: fmt.Sprintf(format, args...)}
	}), slackLink: link}, nil
}
