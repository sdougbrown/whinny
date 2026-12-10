package apronlink

import (
	"context"

	"github.com/sdougbrown/whinny/internal/apronws"
	"github.com/sdougbrown/whinny/internal/transport"
)

type provider struct {
	apronws.RoomClient
	*apronLink
}

func (p *provider) SetOnReconnect(fn func()) { p.apronLink.SetOnReconnect(fn) }

func OpenTransport(ctx context.Context, settings transport.Settings) (transport.Transport, error) {
	client, err := apronws.Connect(ctx, apronws.Options{URL: settings.URL, Token: settings.Token})
	if err != nil {
		return nil, err
	}
	return &provider{RoomClient: apronws.RoomClient{Client: client}, apronLink: New(client)}, nil
}
