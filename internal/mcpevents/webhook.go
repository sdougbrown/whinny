package mcpevents

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

func same(a, b []byte) bool { return hmac.Equal(a, b) }

func signingKey(secret string) ([]byte, error) {
	raw, ok := strings.CutPrefix(secret, "whsec_")
	if !ok {
		return nil, errors.New("missing signing secret")
	}
	key, err := base64.StdEncoding.Strict().DecodeString(raw)
	if err != nil || len(key) < 24 || len(key) > 64 {
		return nil, errors.New("invalid signing key")
	}
	return key, nil
}

func (s *Server) validCallback(raw string) bool {
	if len(raw) > 2048 {
		return false
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.User != nil || u.Fragment != "" ||
		(u.Port() != "" && u.Port() != "443") || u.Hostname() == "" {
		return false
	}
	for _, c := range u.Hostname() {
		if c > 127 {
			return false
		}
	}
	if _, err := netip.ParseAddr(u.Hostname()); err == nil {
		return false
	}
	return slices.Contains(s.cfg.CallbackHosts, strings.ToLower(u.Hostname()))
}

func signedHeaders(id, subID string, key, body []byte, at time.Time) http.Header {
	stamp := strconv.FormatInt(at.Unix(), 10)
	mac := hmac.New(sha256.New, key)
	_, _ = io.WriteString(mac, id+"."+stamp+".")
	_, _ = mac.Write(body)
	h := make(http.Header)
	h.Set("Content-Type", "application/json")
	h.Set("webhook-id", id)
	h.Set("webhook-timestamp", stamp)
	h.Set("webhook-signature", "v1,"+base64.StdEncoding.EncodeToString(mac.Sum(nil)))
	h.Set("X-MCP-Subscription-Id", subID)
	return h
}

// Require globally routed unicast, additionally excluding IANA special-use
// prefixes that Go classifies as global unicast.
var deniedPrefixes = func() []netip.Prefix {
	var out []netip.Prefix
	for _, s := range []string{
		"0.0.0.0/8", "100.64.0.0/10", "192.0.0.0/24", "192.0.2.0/24", "192.88.99.0/24",
		"198.18.0.0/15", "198.51.100.0/24", "203.0.113.0/24", "240.0.0.0/4",
		"2001::/23", "2001:db8::/32", "2002::/16", "3fff::/20",
	} {
		out = append(out, netip.MustParsePrefix(s))
	}
	return out
}()

func publicAddress(addr netip.Addr) bool {
	ip := addr.Unmap()
	if !ip.IsGlobalUnicast() || ip.IsPrivate() || ip.Zone() != "" {
		return false
	}
	for _, p := range deniedPrefixes {
		if p.Contains(ip) {
			return false
		}
	}
	return ip.Is4() || netip.MustParsePrefix("2000::/3").Contains(ip)
}

// callbackRequest builds the signed POST the webhook transport sends for
// one delivery: it resolves the signing key, marshals the payload, and
// sets the verification (webhook-id, webhook-timestamp,
// webhook-signature) and identity (X-MCP-Subscription-Id) headers.
func callbackRequest(ctx context.Context, sub subscription, id string, payload any) (*http.Request, error) {
	key, err := signingKey(sub.Delivery.Secret)
	if err != nil {
		return nil, err
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, sub.Delivery.URL, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header = signedHeaders(id, sub.ID, key, body, time.Now())
	return req, nil
}

func makePoster() func(context.Context, subscription, string, any, any) error {
	return func(ctx context.Context, sub subscription, id string, payload, out any) error {
		ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
		var mu sync.Mutex
		var dialing sync.WaitGroup
		stopped := false
		defer func() {
			mu.Lock()
			stopped = true
			cancel()
			mu.Unlock()
			dialing.Wait()
		}()
		dialer := &net.Dialer{Timeout: 4 * time.Second}
		client := &http.Client{
			Timeout:       8 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
			Transport: &http.Transport{
				// Do not use environment proxies. Dial only a resolved and
				// validated address; TLS still authenticates the URL hostname.
				DialTLSContext: func(_ context.Context, network, address string) (net.Conn, error) {
					mu.Lock()
					if stopped || ctx.Err() != nil {
						mu.Unlock()
						return nil, context.Canceled
					}
					dialing.Add(1)
					mu.Unlock()
					defer dialing.Done()
					host, port, err := net.SplitHostPort(address)
					if err != nil || port != "443" {
						return nil, errors.New("invalid callback address")
					}
					ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
					if err != nil || len(ips) == 0 {
						return nil, errors.New("callback DNS lookup failed")
					}
					for _, ip := range ips {
						if !publicAddress(ip) {
							return nil, errors.New("private or non-public callback address")
						}
					}
					for _, ip := range ips {
						tlsDialer := tls.Dialer{NetDialer: dialer, Config: &tls.Config{ServerName: host, MinVersion: tls.VersionTLS12}}
						conn, err := tlsDialer.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
						if err == nil {
							return conn, nil
						}
					}
					return nil, errors.New("could not connect to callback")
				},
				DisableKeepAlives: true,
			},
		}
		req, err := callbackRequest(ctx, sub, id, payload)
		if err != nil {
			return err
		}
		res, err := client.Do(req)
		if err != nil {
			return err
		}
		defer res.Body.Close()
		if res.StatusCode < 200 || res.StatusCode >= 300 {
			return errors.New("non-success callback status")
		}
		if out != nil {
			return decode(io.LimitReader(res.Body, 4096), out)
		}
		return nil
	}
}
