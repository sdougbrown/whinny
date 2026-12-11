package providerimage

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
)

func TestSlackFetcherRefusesInitialHTTP(t *testing.T) {
	var fetched atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fetched.Store(true)
		w.Write([]byte("image"))
	}))
	t.Cleanup(srv.Close)
	f := newSlackFetcher("fixture-token")
	f.hostAllowed = func(string) bool { return true }
	if _, _, err := f.Fetch(context.Background(), srv.URL); err == nil {
		t.Error("initial HTTP fetch succeeded")
	}
	if fetched.Load() {
		t.Error("sent a request before checking HTTPS")
	}
}

// TestSlackFetcherSendsBearerAuth: the Slack fetcher sends the bot
// token as a bearer header and returns the bytes and media type.
func TestSlackFetcherSendsBearerAuth(t *testing.T) {
	png := append([]byte{0x89, 'P', 'N', 'G', 0x0D, 0x0A, 0x1A, 0x0A}, bytes.Repeat([]byte{0}, 100)...)
	var gotAuth string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "image/png")
		w.Write(png)
	}))
	defer srv.Close()

	f := newSlackFetcher("xoxb-test-token")
	f.hostAllowed = func(string) bool { return true }
	f.client.Transport = srv.Client().Transport
	data, media, err := f.Fetch(context.Background(), srv.URL)
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if gotAuth != "Bearer xoxb-test-token" {
		t.Errorf("authorization = %q, want the bot token bearer", gotAuth)
	}
	if !bytes.Equal(data, png) {
		t.Errorf("bytes = %d long, want %d", len(data), len(png))
	}
	if media != "image/png" {
		t.Errorf("media = %q, want image/png", media)
	}
}

// TestSlackFetcherRefusesOffOrigin: a URL off a slack.com host is
// refused without a fetch (SSRF guard).
func TestSlackFetcherRefusesOffOrigin(t *testing.T) {
	fetched := false
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fetched = true
		w.Write([]byte("x"))
	}))
	defer srv.Close()

	f := newSlackFetcher("xoxb-test-token")
	if _, _, err := f.Fetch(context.Background(), srv.URL); err == nil {
		t.Error("off-origin fetch succeeded, want refused")
	}
	if fetched {
		t.Error("off-origin URL was fetched, want refused")
	}
}

// TestSlackFetcherRefusesOffOriginRedirect: a fetch that redirects off
// the allowed host is refused (the CheckRedirect guard).
func TestSlackFetcherRefusesOffOriginRedirect(t *testing.T) {
	otherFetched := false
	other := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		otherFetched = true
		w.Write([]byte("x"))
	}))
	defer other.Close()
	origin := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL, http.StatusFound)
	}))
	defer origin.Close()

	f := newSlackFetcher("xoxb-test-token")
	// The origin host is allowed; the redirect target is not.
	ou, _ := url.Parse(origin.URL)
	f.hostAllowed = func(host string) bool { return host == ou.Host }
	f.client.Transport = origin.Client().Transport
	if _, _, err := f.Fetch(context.Background(), origin.URL); err == nil || !strings.Contains(err.Error(), "refusing redirect") {
		t.Fatalf("Fetch = %v, want refusal at the redirect", err)
	}
	if otherFetched {
		t.Error("redirect target was fetched, want refused")
	}
}

// TestSlackFetcherRefusesDowngrade: a redirect to a slack.com host
// over http is refused — the posture is scheme-and-host, matching the
// apron fetcher.
func TestSlackFetcherRefusesDowngrade(t *testing.T) {
	var calls int
	ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if calls == 1 {
			http.Redirect(w, r, "http://files.slack.com/img.png", http.StatusFound)
			return
		}
		w.Write([]byte("plaintext"))
	}))
	t.Cleanup(ts.Close)
	f := newSlackFetcher("xoxb-test")
	// The origin host is allowed; the redirect downgrades to http.
	f.hostAllowed = func(string) bool { return true }
	f.client.Transport = ts.Client().Transport
	_, _, err := f.Fetch(context.Background(), ts.URL+"/start")
	if err == nil || !strings.Contains(err.Error(), "refusing redirect") {
		t.Fatalf("err = %v, want an https refusal", err)
	}
}
