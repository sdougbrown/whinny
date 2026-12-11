package daemon

import (
	"github.com/sdougbrown/whinny/internal/providerimage"
	"github.com/sdougbrown/whinny/internal/transport"
	"testing"
)

func mustApronFetcher(t *testing.T, url string) transport.ImageFetcher {
	t.Helper()
	f, err := providerimage.Apron(url)
	if err != nil {
		t.Fatal(err)
	}
	return f
}
