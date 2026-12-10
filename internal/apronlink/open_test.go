package apronlink

import (
	"context"
	"testing"
	"time"

	"github.com/sdougbrown/whinny/internal/apronws/apronfake"
	"github.com/sdougbrown/whinny/internal/transport"
)

func TestOpenTransport(t *testing.T) {
	f := apronfake.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() {
		fc, err := f.WaitConn(1)
		if err != nil {
			f.ReportError(err)
			return
		}
		if err := fc.Handshake(ctx, 30); err != nil {
			f.ReportError(err)
		}
	}()
	p, err := OpenTransport(ctx, transport.Settings{URL: f.WSURL(), Token: "test-token"})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if _, ok := p.(transport.Joiner); !ok {
		t.Error("joining unavailable")
	}
	if _, ok := p.(transport.ThreadCreator); !ok {
		t.Error("thread creation unavailable")
	}
	if _, ok := p.(transport.Reactions); !ok {
		t.Error("reactions unavailable")
	}
	if _, ok := p.(interface{ SetOnReconnect(func()) }); !ok {
		t.Error("reconnect hook unavailable")
	}
	if _, ok := p.(interface {
		SetTombstoneFeed(func(string, string, string))
	}); !ok {
		t.Error("tombstone hook unavailable")
	}
}
