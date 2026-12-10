package cli

import (
	"github.com/sdougbrown/whinny/internal/slack"
	"github.com/sdougbrown/whinny/internal/slacklink"
)

type SlackClient = slacklink.SlackClient

func NewSlackClient(api *slack.Client) *SlackClient {
	return slacklink.NewSlackClient(api, UsageErrorf)
}
