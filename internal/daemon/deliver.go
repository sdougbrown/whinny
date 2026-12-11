package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/sdougbrown/whinny/internal/transport"
)

// Deliverer delivers one wake envelope to one agent.
type Deliverer interface {
	Deliver(ctx context.Context, agent string, env Envelope) error
}

// NewDeliverer builds the deliverer for cfg.Deliver. The feed backend
// writes JSON lines to stdout and fetches image embeds into a temp
// directory it owns; the returned cleanup removes that directory and is
// safe to call nil. exec and resume share the spawn shape: the envelope
// goes to the command's stdin.
func NewDeliverer(cfg Config, stdout io.Writer, fetch transport.ImageFetcher) (Deliverer, func(), error) {
	switch cfg.Deliver {
	case DeliverExec, DeliverResume:
		return &execDeliverer{cmd: cfg.ExecCmd}, func() {}, nil
	case DeliverSocket:
		return &socketDeliverer{url: cfg.SocketURL, client: &http.Client{Timeout: SocketTimeout}}, func() {}, nil
	case DeliverFeed:
		f := &feedDeliverer{out: stdout, fetch: fetch}
		return f, func() { f.cleanup() }, nil
	default:
		return nil, nil, fmt.Errorf("daemon: unknown deliver backend %q", cfg.Deliver)
	}
}

// execDeliverer spawns cmd per wake, writes the envelope to stdin, and
// waits (bounded by ExecWaitTimeout). A non-zero exit or spawn failure is
// returned: the caller logs and moves on — the queue is already drained,
// and a failed delivery is at-most-once by the store's contract, but the
// shared expiry path needs to know to keep the watch for the next sweep.
type execDeliverer struct {
	cmd []string
}

func (d *execDeliverer) Deliver(ctx context.Context, _ string, env Envelope) error {
	ctx, cancel := context.WithTimeout(ctx, ExecWaitTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, d.cmd[0], d.cmd[1:]...)
	cmd.Stdin = strings.NewReader(env.Text)
	cmd.Stdout = io.Discard
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

// socketDeliverer POSTs {"text": env, "agent": agent} to the socket URL.
// A failed POST is logged and dropped, like exec: the durable queue has
// already released the wake.
type socketDeliverer struct {
	url    string
	client *http.Client
}

func (d *socketDeliverer) Deliver(ctx context.Context, agent string, env Envelope) error {
	body, err := json.Marshal(map[string]string{"text": env.Text, "agent": agent})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := d.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		log.Printf("daemon: deliver via socket %s: %v", d.url, err)
		return nil
	}
	resp.Body.Close()
	if resp.StatusCode >= 300 {
		log.Printf("daemon: deliver via socket %s: status %d", d.url, resp.StatusCode)
	}
	return nil
}

// FeedRecord is one feed-backend delivery: a JSON line on the daemon's
// stdout, the poo feed contract's shape.
type FeedRecord struct {
	Text  string         `json:"text"`
	From  string         `json:"from"`
	Image *FeedImage     `json:"image,omitempty"`
	Data  map[string]any `json:"data,omitempty"`
}

// FeedImage is a local file reference to a fetched image embed.
type FeedImage struct {
	Path  string `json:"path"`
	Media string `json:"media"`
}

// feedDeliverer writes FeedRecord JSON lines to stdout. When the
// triggering message carried an image embed (Envelope.ImageURL), the
// embed bytes are fetched into a per-run temp directory and referenced
// by path — never base64, never a URL for the consumer to fetch.
//
// The injected fetcher owns the image origin policy. Fetches are bounded
// by a timeout, and the temp directory is capped at maxImageFiles files.
type feedDeliverer struct {
	out     io.Writer
	outMu   sync.Mutex // guards out: queue flushes are concurrent
	fetch   transport.ImageFetcher
	dir     string
	dirMu   sync.Mutex
	filesMu sync.Mutex
	files   []string // FIFO order of written files
}

// maxImageFiles caps the image temp directory; the oldest file is
// evicted before a new one is written.
const maxImageFiles = 50

// imageFetchTimeout bounds one image fetch.
const imageFetchTimeout = 5 * time.Second

// getDir returns the image temp directory, creating it on first use.
func (d *feedDeliverer) getDir() (string, error) {
	d.dirMu.Lock()
	defer d.dirMu.Unlock()
	if d.dir == "" {
		dir, err := os.MkdirTemp("", "whinny-daemon-images-")
		if err != nil {
			return "", err
		}
		d.dir = dir
	}
	return d.dir, nil
}

func (d *feedDeliverer) Deliver(ctx context.Context, _ string, env Envelope) error {
	rec := FeedRecord{Text: env.Text, From: env.From, Data: env.Data}
	if env.ImageURL != "" && d.fetch != nil {
		if img, err := d.fetchImage(ctx, env.ImageURL); err != nil {
			log.Printf("daemon: fetch image embed %s: %v", env.ImageURL, err)
		} else {
			rec.Image = img
		}
	}
	b, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	d.outMu.Lock()
	_, err = d.out.Write(append(b, '\n'))
	d.outMu.Unlock()
	return err
}

// fetchImage fetches url through the transport's fetcher (bounded by
// the 5s timeout at the call site), writes the bytes to the temp
// directory, and reports the media type: the response's Content-Type
// when it is image-specific, else a sniff of the first 512 bytes
// (headers lie).
func (d *feedDeliverer) fetchImage(ctx context.Context, rawURL string) (*FeedImage, error) {
	fetchCtx, cancel := context.WithTimeout(ctx, imageFetchTimeout)
	defer cancel()
	body, media, err := d.fetch.Fetch(fetchCtx, rawURL)
	if err != nil {
		return nil, err
	}
	if media == "" || media == "application/octet-stream" {
		media = http.DetectContentType(body)
	}
	dir, err := d.getDir()
	if err != nil {
		return nil, err
	}
	// Cap the temp directory: evict the oldest file before writing a
	// new one.
	d.filesMu.Lock()
	if len(d.files) >= maxImageFiles {
		oldest := d.files[0]
		d.files = d.files[1:]
		os.Remove(oldest)
	}
	d.filesMu.Unlock()
	f, err := os.CreateTemp(dir, "embed-*")
	if err != nil {
		return nil, err
	}
	if _, err := f.Write(body); err != nil {
		f.Close()
		os.Remove(f.Name())
		return nil, err
	}
	if err := f.Close(); err != nil {
		os.Remove(f.Name())
		return nil, err
	}
	d.filesMu.Lock()
	d.files = append(d.files, f.Name())
	d.filesMu.Unlock()
	return &FeedImage{Path: f.Name(), Media: media}, nil
}

func (d *feedDeliverer) cleanup() {
	d.dirMu.Lock()
	dir := d.dir
	d.dirMu.Unlock()
	if dir != "" {
		os.RemoveAll(dir)
	}
}
