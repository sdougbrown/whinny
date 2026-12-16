package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"maps"
	"strings"
	"sync"
	"time"

	"github.com/sdougbrown/whinny/internal/store"
	"github.com/sdougbrown/whinny/internal/transport"
	"github.com/sdougbrown/whinny/internal/watch"
	"github.com/sdougbrown/whinny/wake"
)

// Ticker is the expiry-sweep tick source; tests inject one they control.
type Ticker interface {
	C() <-chan time.Time
	Stop()
}

// realTicker adapts time.Ticker to Ticker.
type realTicker struct{ t *time.Ticker }

func (t realTicker) C() <-chan time.Time { return t.t.C }
func (t realTicker) Stop()               { t.t.Stop() }

// newRealTicker builds the production ticker.
func newRealTicker(d time.Duration) Ticker { return realTicker{t: time.NewTicker(d)} }

// Deps carries the daemon's dependencies. If Link is nil, Run opens and owns a transport.
type Deps struct {
	Open     transport.Open
	Settings transport.Settings
	Link     Link
	Store    *store.Store
	Deliver  Deliverer
	// ObserveReply receives distinct replies independently of the room cursor.
	ObserveReply func(LinkEvent)
	// Clock is the policy's time source (ambient gate valves). Nil falls
	// back to Now.
	Clock wake.Clock
	// Now is the wall clock for store timestamps, expiry, and the sweep.
	// Nil falls back to time.Now.
	Now func() time.Time
	// Ticker builds the expiry-sweep tick source. Nil falls back to a
	// real ticker on ExpirySweepInterval.
	Ticker func(time.Duration) Ticker
	// Wait is the pause between history-lookup retries. Nil falls back
	// to time.Sleep.
	Wait func(time.Duration)
}

// daemon is the run-loop state: one connected link, one store, one
// deliverer.
type daemon struct {
	tailChanges        chan struct{}
	cfg                Config
	store              *store.Store
	link               Link
	dlv                Deliverer
	observeReply       func(LinkEvent)
	observed           map[[2]string]bool
	observedOrder      [][2]string
	reactionEvents     map[string]struct{}
	reactionEventOrder []string
	now                func() time.Time
	clock              wake.Clock
	gate               *wake.AmbientGate
	class              wake.Classifier
	hist               *historyCache
	wait               func(time.Duration)
	// procMu serializes record handling between the live loop and the
	// reconnect catch-up goroutine: the cursor dedupe is check-then-act
	// (GetCursor then SetCursor, with no store-side lock spanning both),
	// so an unlocked overlap lets one message evaluate twice. Queue flushes and ordered callbacks
	// run outside the lock. Unordered shared dispatch stays serialized
	// until its event ID is recorded.
	// Deliver must not re-enter handleEvent.
	procMu sync.Mutex
}

// Run drives the daemon until ctx is done: it validates the config
// (including the delivery backend, before any connection is attempted),
// uses the injected link or opens a transport, drains stale queued wakes for its agent, then
// loops over inbound events and the expiry sweep. It returns nil on
// clean shutdown (ctx cancel or link close).
func Run(ctx context.Context, cfg Config, deps Deps) error {
	cfg = cfg.WithDefaults()
	if err := cfg.Validate(); err != nil {
		return err
	}
	// The backend is validated before the connection is attempted: a
	// misconfigured backend is rejected without touching the network.
	if err := cfg.ValidateBackend(); err != nil {
		return err
	}
	if deps.Store == nil {
		return errNilDep("store")
	}
	if deps.Deliver == nil {
		return errNilDep("deliverer")
	}
	now := deps.Now
	if now == nil {
		now = time.Now
	}
	clock := deps.Clock
	if clock == nil {
		clock = clockFunc(now)
	}
	newTicker := deps.Ticker
	if newTicker == nil {
		newTicker = newRealTicker
	}
	wait := deps.Wait
	if wait == nil {
		wait = time.Sleep
	}

	d := &daemon{
		cfg:          cfg,
		store:        deps.Store,
		dlv:          deps.Deliver,
		observeReply: deps.ObserveReply,
		now:          now,
		clock:        clock,
		gate:         newAmbientGate(cfg),
		class:        classifierClient(cfg),
		wait:         wait,
	}

	// Reconnect catch-up: when the connection drops and reconnects, the
	// messages missed in the gap are replayed from history (the cursor
	// bounds the window). The hook runs in its own goroutine, off the
	// transport's read loop.
	catchUp := func() { d.catchUp(ctx) }

	d.link = deps.Link
	if d.link == nil {
		if deps.Open == nil {
			return errNilDep("transport opener")
		}
		link, err := deps.Open(ctx, deps.Settings)
		if err != nil {
			return err
		}
		if link == nil {
			return errNilDep("transport")
		}
		defer link.Close()
		d.link = link
	}
	if identity, ok := d.link.(interface{ SelfUserID() string }); ok {
		if id := identity.SelfUserID(); id != "" {
			if cfg.Self.UserID != "" && cfg.Self.UserID != id {
				log.Printf("daemon: configured self.user_id %q does not match resolved identity %q; using resolved identity", cfg.Self.UserID, id)
			}
			d.cfg.Self.UserID = id
		}
	}
	if d.cfg.Self.UserID == "" {
		return fmt.Errorf("daemon: self.user_id is empty: transport did not resolve an identity")
	}
	log.Printf("daemon: connected to %s", cfg.Transport)
	d.hist = newHistoryCache(d.link)
	if observer, ok := d.link.(transport.TailObserver); ok {
		d.tailChanges = make(chan struct{}, 1)
		child, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		poll := newTicker(TailPollInterval)
		go func() { defer close(done); d.reportTails(child, observer, poll) }()
		defer func() { cancel(); <-done }()
	}
	// A delete tombstone carries no body to evaluate, but its author is
	// recorded so a later reply to the deleted message resolves; the
	// adapter forwards tombstones to this callback. Slack's
	// message_deleted events carry no author, so the Slack link never
	// implements this hook: deleted-message authors are unresolvable
	// on Slack (a Slack-specific limitation; apron's tombstones do
	// feed the cache).
	if f, ok := d.link.(interface {
		SetTombstoneFeed(func(string, string, string))
	}); ok {
		f.SetTombstoneFeed(d.hist.feed)
	}
	// The reconnect hook is optional: an apron link forwards it to the
	// client; a link without the hook simply never replays on reconnect.
	if r, ok := d.link.(interface{ SetOnReconnect(func()) }); ok {
		r.SetOnReconnect(catchUp)
	}

	// Drain stale queue entries for this agent before the loop: a wake
	// enqueued before a crash fires now. The store's dequeue is
	// at-most-once; that contract is accepted here.
	if err := d.drain(ctx); err != nil {
		// A canceled context means we are shutting down anyway; the
		// queued wakes stay put for the next start.
		if ctx.Err() != nil {
			return nil
		}
		return err
	}

	// Start catch-up: replay the messages missed while the daemon was
	// down, before the live loop begins.
	d.catchUp(ctx)

	subscribe := d.autoSubscribe(ctx)
	tick := newTicker(ExpirySweepInterval)
	defer tick.Stop()

	events, err := d.link.Events(ctx)
	if err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C():
			d.expireDue(ctx)
		case ev, ok := <-events:
			if !ok {
				return nil
			}
			d.handleEvent(ctx, ev, subscribe)
		}
	}
}

func errNilDep(name string) error {
	return &nilDepError{name: name}
}

type nilDepError struct{ name string }

func (e *nilDepError) Error() string { return "daemon: nil " + e.name + " in Deps" }

// newAmbientGate builds the gate for the ambient config, or nil when
// the gate is disabled. The gate is forced off for the Slack transport:
// Slack has no quiet/mute mapping, so ambient wakes there could not be
// silenced.
func newAmbientGate(cfg Config) *wake.AmbientGate {
	if cfg.Ambient.Endpoint == "" || cfg.Transport == TransportSlack {
		return nil
	}
	return wake.NewAmbientGate(cfg.Ambient.MinSpacing, cfg.Ambient.MaxPerHour)
}

// autoSubscribe reads the self-subscription flag once at startup: on
// unless the store meta carries auto_subscribe=off.
func (d *daemon) autoSubscribe(ctx context.Context) bool {
	v, err := d.store.GetMeta(ctx, MetaAutoSubscribe)
	if err != nil {
		log.Printf("daemon: read %s meta: %v", MetaAutoSubscribe, err)
		return true
	}
	return v != MetaAutoSubscribeOff
}

// drain delivers and removes every queued wake for this agent.
func (d *daemon) drain(ctx context.Context) error {
	return d.flushQueue(ctx)
}

// catchUp replays the messages missed while the daemon was down (or
// disconnected): for each joined room, it fetches the history since the
// room's cursor, runs each message through the record handler
// oldest-first, and lets the handler advance the cursor. Bounded to
// catchUpLimit messages per room.
const catchUpLimit = 200

func (d *daemon) catchUp(ctx context.Context) {
	rooms, err := d.link.Rooms(ctx)
	if err != nil {
		log.Printf("daemon: catch-up room list: %v", err)
		return
	}
	subscribe := d.autoSubscribe(ctx)
	for _, room := range rooms {
		cursor, err := d.store.GetCursor(ctx, room.ID)
		if err != nil {
			log.Printf("daemon: catch-up cursor %s: %v", room.ID, err)
			continue
		}
		events, err := d.link.Replay(ctx, room.ID, cursor, catchUpLimit)
		if err != nil {
			log.Printf("daemon: catch-up history %s: %v", room.ID, err)
			continue
		}
		for _, ev := range events {
			d.handleEvent(ctx, ev, subscribe)
		}
	}
}

func (d *daemon) wakePeers(ev LinkEvent) wake.Peers {
	if ev.Trust != transport.TrustBot {
		return d.cfg.Peers
	}
	peers := make(wake.Peers, len(d.cfg.Peers)+1)
	maps.Copy(peers, d.cfg.Peers)
	peers[ev.Msg.From.UserID] = wake.Peer{IsBot: true}
	return peers
}

// handleEvent processes one inbound event. Two-phase resolution: the
// reply-author lookup (a network call with a bounded retry) runs
// outside procMu — holding the lock across it would stall the live
// loop and catch-up. The author is pre-resolved before the lock, only
// when the resident evaluation will actually need it: a non-self reply
// in resident mode that is not a duplicate (a shared daemon never
// wakes on replies, a self-post never wakes via reply, and a duplicate
// is skipped by the dedupe). procMu is then held only across the
// cursor check-then-act dedupe, evaluation, and enqueue; delivery (the
// queue flush and shared callbacks) runs after the lock is released so
// a slow deliverer cannot stall live processing or catch-up.
func (d *daemon) handleEvent(ctx context.Context, ev LinkEvent, subscribe bool) {
	switch ev.Trust {
	case "", transport.TrustOwner, transport.TrustOther:
	case transport.TrustBot:
		ev.FromBot = true
	default:
		log.Printf("daemon: unknown sender trust %q, using other", ev.Trust)
		ev.Trust = transport.TrustOther
	}
	var flush bool
	var err error
	if ev.Handled != nil {
		err = ctx.Err()
	}
	if err == nil {
		switch ev.Kind {
		case KindReaction:
			flush, err = d.handleReaction(ctx, ev)
		case KindMessage:
			flush, err = d.handleMessage(ctx, ev, subscribe)
		}
	}
	if ev.Handled != nil {
		if err == nil && !flush {
			err = ctx.Err()
		}
		ev.Handled(err)
	}
	if flush {
		d.flushQueue(ctx)
	}
}

func (d *daemon) handleMessage(ctx context.Context, ev LinkEvent, subscribe bool) (bool, error) {
	if ev.Unordered && ev.EventID == "" {
		log.Printf("daemon: drop unordered event in %s: %v", ev.RoomID, transport.ErrInvalidEvent)
		return false, transport.ErrInvalidEvent
	}
	// Resolve outside procMu only when the local reply trigger is enabled.
	var author string
	var authorOK bool
	var authorErr error
	if d.cfg.Mode == ModeResident && !ev.WatchOnly && !validWake(ev.Wake) && ev.Msg.ReplyTo != "" && ev.Msg.From.UserID != d.cfg.Self.UserID {
		var lookup bool
		if ev.Unordered {
			seen, err := d.store.Seen(ctx, ev.EventID)
			lookup = err != nil || !seen
		} else {
			cursor, err := d.store.GetCursor(ctx, ev.RoomID)
			lookup = err != nil || ev.Cursor > cursor
		}
		if lookup {
			author, authorOK, authorErr = d.lookupAuthor(ctx, ev.RoomID, ev.Msg.ReplyTo)
		}
	}
	d.procMu.Lock()
	deliveries, flush, err := d.processEvent(ctx, ev, subscribe, author, authorOK, authorErr)
	d.procMu.Unlock()
	for _, h := range deliveries {
		d.deliverShared(ctx, h)
	}
	return flush, err
}

// processEvent deduplicates and evaluates under procMu. The caller handles
// any remaining deliveries or queue flush after releasing the lock.
func (d *daemon) processEvent(ctx context.Context, ev LinkEvent, subscribe bool, author string, authorOK bool, authorErr error) (deliveries []sharedHit, flush bool, err error) {
	m := ev.Msg
	if ev.Unordered {
		seen, err := d.store.Seen(ctx, ev.EventID)
		if err != nil || seen {
			return nil, false, err
		}
	}
	if d.observeReply != nil && m.ReplyTo != "" && m.From.UserID != d.cfg.Self.UserID &&
		!ev.FromBot && !ev.LiveEdit && !d.isPeer(m.From.UserID) && m.From.UserID != "" && !strings.HasPrefix(m.From.UserID, "bot:") {
		key := [2]string{ev.RoomID, m.MessageID}
		if d.observed == nil {
			d.observed = map[[2]string]bool{}
		}
		if !d.observed[key] {
			if len(d.observedOrder) == 4096 {
				delete(d.observed, d.observedOrder[0])
				d.observedOrder = d.observedOrder[1:]
			}
			d.observed[key] = true
			d.observedOrder = append(d.observedOrder, key)
			d.observeReply(ev)
		}
	}
	if !ev.Unordered {
		cursor, getErr := d.store.GetCursor(ctx, ev.RoomID)
		if getErr != nil {
			log.Printf("daemon: get cursor %s: %v", ev.RoomID, getErr)
		} else if ev.Cursor <= cursor {
			return nil, false, nil
		}
		if ev.Handled == nil {
			d.advanceCursor(ctx, ev)
		} else {
			defer func() {
				if err == nil {
					d.advanceCursor(ctx, ev)
				}
			}()
		}
	}
	d.hist.feed(m.MessageID, ev.RoomID, m.From.UserID)
	if m.From.UserID == d.cfg.Self.UserID {
		return nil, false, d.subscribeOwnThread(ctx, ev, subscribe)
	}
	watches, err := d.roomWatches(ctx, ev)
	if err != nil {
		return nil, false, err
	}
	if d.cfg.Mode == ModeShared {
		hits := d.handleSharedLocked(ctx, ev, watches)
		if !ev.Unordered {
			return hits, false, nil
		}
		// Record the event as seen under procMu so a replay cannot race it, then
		// let the caller dispatch after unlocking, like the ordered path.
		if err := d.store.CommitUnordered(ctx, ev.EventID, ev.RoomID, nil, nil, nil, d.now()); err != nil {
			log.Printf("daemon: mark seen %s: %v", ev.EventID, err)
		}
		return hits, false, nil
	}
	flush, err = d.handleResidentLocked(ctx, ev, watches, author, authorOK, authorErr)
	return nil, flush, err
}

// handleReaction wakes for a human reaction on the bot's own message.
// Events with an ID use bounded in-memory dedupe independent of the
// message cursor; other events use the transport's room cursor. The
// target author comes from the event or the reply-author cache. Watches
// never match reactions, so this path is resident-only.
func (d *daemon) handleReaction(ctx context.Context, ev LinkEvent) (bool, error) {
	if d.cfg.Mode == ModeShared || ev.Rec == nil || ev.Trust == transport.TrustBot {
		return false, nil
	}
	// Only sets by someone outside the firebreak can wake: the bot's
	// own reaction sets (its own acks) never do, and a peer bot's
	// neither, matching the self-post firebreak — two bots acking each
	// other with reactions must not wake each other.
	var sets []transport.ReactionSet
	for _, s := range ev.Rec.Reactions {
		if s.From.UserID == d.cfg.Self.UserID || d.isPeer(s.From.UserID) {
			// An event-wide owner label may belong to the filtered reactor.
			if ev.Trust == transport.TrustOwner {
				ev.Trust = transport.TrustOther
			}
			continue
		}
		sets = append(sets, s)
	}
	if len(sets) == 0 {
		return false, nil
	}
	// Check for duplicates before a possible network author lookup.
	if ev.EventID != "" {
		d.procMu.Lock()
		_, seen := d.reactionEvents[ev.EventID]
		d.procMu.Unlock()
		if seen {
			return false, nil
		}
	} else {
		cursor, err := d.store.GetCursor(ctx, ev.RoomID)
		if err != nil {
			log.Printf("daemon: get cursor %s: %v", ev.RoomID, err)
		} else if ev.Cursor <= cursor {
			return false, nil
		}
	}
	author := ev.ReactionAuthorID
	if author == "" {
		var ok bool
		var err error
		author, ok, err = d.lookupAuthor(ctx, ev.RoomID, ev.Rec.MessageID)
		if err != nil || !ok {
			return false, nil
		}
	}
	if author != d.cfg.Self.UserID {
		return false, nil
	}
	// The envelope carries only the sets that passed the firebreak, so
	// the wake never names the bot's own (or a peer's) set.
	rec := *ev.Rec
	rec.Reactions = sets
	// Recheck under procMu so concurrent processing cannot enqueue twice.
	d.procMu.Lock()
	if ev.EventID != "" {
		if _, seen := d.reactionEvents[ev.EventID]; seen {
			d.procMu.Unlock()
			return false, nil
		}
	} else {
		cursor, err := d.store.GetCursor(ctx, ev.RoomID)
		if err != nil {
			log.Printf("daemon: get cursor %s: %v", ev.RoomID, err)
		} else if ev.Cursor <= cursor {
			d.procMu.Unlock()
			return false, nil
		}
		if ev.Handled == nil {
			d.advanceCursor(ctx, ev)
		}
	}
	payload, err := encodePayload(d.cfg.reactionEnvelope(rec, ev.Trust))
	if err != nil {
		log.Printf("daemon: encode wake: %v", err)
		d.procMu.Unlock()
		return false, err
	}
	if _, err := d.store.EnqueueWake(ctx, store.Wake{Agent: d.cfg.Agent, Payload: payload}, d.now()); err != nil {
		log.Printf("daemon: enqueue wake: %v", err)
		d.procMu.Unlock()
		return false, err
	}
	if ev.EventID != "" {
		if d.reactionEvents == nil {
			d.reactionEvents = make(map[string]struct{})
		}
		if len(d.reactionEventOrder) == maxSeen {
			delete(d.reactionEvents, d.reactionEventOrder[0])
			d.reactionEventOrder = d.reactionEventOrder[1:]
		}
		d.reactionEvents[ev.EventID] = struct{}{}
		d.reactionEventOrder = append(d.reactionEventOrder, ev.EventID)
	} else if ev.Handled != nil {
		d.advanceCursor(ctx, ev)
	}
	d.procMu.Unlock()
	return true, nil
}

func (d *daemon) advanceCursor(ctx context.Context, ev LinkEvent) {
	if err := d.store.SetCursor(ctx, ev.RoomID, ev.Cursor); err != nil {
		log.Printf("daemon: set cursor %s: %v", ev.RoomID, err)
	}
}

// isPeer reports whether userID names a peer bot in the config's peers
// map (a peer's IsBot flag; a human peer is not a bot).
func (d *daemon) isPeer(userID string) bool {
	return wake.IsBot(d.cfg.Peers, userID)
}

// Self-posts never wake the bot, even when the transport supplies a trigger.
func (d *daemon) subscribeOwnThread(ctx context.Context, ev LinkEvent, subscribe bool) error {
	now := d.now()
	var follow *store.Watch
	if subscribe {
		thread := ev.Msg.ReplyTo
		ttl := DefaultSubscribeTTL
		var once *bool
		if policy, ok := d.link.(transport.ThreadPolicy); ok {
			persistent, seconds, onRoot := policy.OwnThreadWatch()
			once = new(!persistent)
			if seconds > 0 {
				ttl = min(seconds, store.MaxTTLSeconds)
			}
			if thread == "" && onRoot {
				thread = ev.Msg.MessageID
			}
		}
		if thread != "" {
			follow = &store.Watch{RoomID: ev.RoomID, Owner: d.cfg.Agent, Kind: watch.KindSubscription, ThreadID: thread, Note: "my thread post", Once: once, ExpiresAt: now.Unix() + int64(ttl)}
		}
	}
	var err error
	if ev.Unordered {
		err = d.store.CommitUnordered(ctx, ev.EventID, ev.RoomID, nil, nil, follow, now)
	} else if follow != nil {
		err = d.store.Subscribe(ctx, *follow, now)
		if err != nil {
			log.Printf("daemon: subscribe own thread: %v", err)
			return nil
		}
	}
	if err == nil && follow != nil {
		d.notifyTails()
	}
	return err
}

func validWake(kind string) bool {
	switch wake.Kind(kind) {
	case wake.KindMention, wake.KindReply, wake.KindWatch, wake.KindAmbient:
		return true
	}
	return false
}

// handleResidentLocked runs the full policy for one message and, on a
// wake, enqueues it for durability and removes fired once-watches. It
// must be called with procMu held; the caller flushes the queue after
// releasing the lock so a slow delivery cannot stall live processing.
// The reply target's author is pre-resolved by the caller (outside
// procMu); the HistoryLookup returns that value without touching the
// network. It reports whether a wake was enqueued (a flush is owed).
func (d *daemon) handleResidentLocked(ctx context.Context, ev LinkEvent, resident []store.Watch, author string, authorOK bool, authorErr error) (bool, error) {
	msg := ev.Msg
	in := wake.In{
		Msg:     msg,
		Self:    d.cfg.Self,
		Peers:   d.wakePeers(ev),
		Watches: resident,
		// The author was pre-resolved outside procMu (see
		// handleEvent); this lookup returns that value without
		// touching the network.
		History: func(ctx context.Context, messageID string) (string, bool, error) {
			return author, authorOK, authorErr
		},
		Classifier: d.class,
		Gate:       d.gate,
		Clock:      d.clock,
	}
	var dec wake.Decision
	if validWake(ev.Wake) {
		dec = wake.EvaluateWatches(ctx, in)
		dec.Wake = true
		dec.Kind = wake.Kind(ev.Wake)
	} else {
		if ev.Wake != "" {
			log.Printf("daemon: unknown wake kind %q", ev.Wake)
		}
		if ev.WatchOnly {
			dec = wake.EvaluateWatches(ctx, in)
		} else {
			dec = wake.Evaluate(ctx, in)
		}
	}
	if !dec.Wake {
		if ev.Unordered {
			return false, d.store.CommitUnordered(ctx, ev.EventID, ev.RoomID, nil, nil, nil, d.now())
		}
		return false, nil
	}
	env := d.cfg.senderEnvelope(BuildEnvelope(dec, msg), msg.From, ev.FromBot, ev.Trust)
	env.ImageURL = ev.ImageURL
	payload, err := encodePayload(env)
	if err != nil {
		log.Printf("daemon: encode wake: %v", err)
		return false, err
	}
	queued := store.Wake{Agent: d.cfg.Agent, Payload: payload}
	if ev.Unordered {
		err := d.store.CommitUnordered(ctx, ev.EventID, ev.RoomID, &queued, dec.RemoveWatchIDs, nil, d.now())
		if err != nil {
			return false, err
		}
		if len(dec.RemoveWatchIDs) > 0 {
			d.notifyTails()
		}
		return true, nil
	}
	if _, err := d.store.EnqueueWake(ctx, queued, d.now()); err != nil {
		log.Printf("daemon: enqueue wake: %v", err)
		return false, err
	}
	for _, id := range dec.RemoveWatchIDs {
		if err := d.store.DeleteWatch(ctx, id); err != nil {
			log.Printf("daemon: delete watch %s: %v", id, err)
		} else {
			d.notifyTails()
		}
	}
	return true, nil
}

// flushQueue delivers and removes every queued wake for this agent.
// Callers may overlap (the live loop's flush and the catch-up
// goroutine's flush run concurrently now that delivery is outside
// procMu): the store's dequeue is a transactional fetch+delete, so a
// wake is still delivered at most once; wake ordering across
// concurrent flushes is best-effort. A dequeue error is logged and
// returned; the caller decides whether it is fatal (the startup drain
// propagates it, the live loop does not).
func (d *daemon) flushQueue(ctx context.Context) error {
	wakes, err := d.store.DequeueWakes(ctx, d.cfg.Agent)
	if err != nil {
		log.Printf("daemon: dequeue wakes: %v", err)
		return err
	}
	for _, w := range wakes {
		if err := d.dlv.Deliver(ctx, w.Agent, decodePayload(w.Payload)); err != nil {
			log.Printf("daemon: deliver wake %d: %v", w.ID, err)
		}
	}
	return nil
}

// lookupAuthor resolves the reply target's author, making up to
// maxAttempts History calls (1 initial + 3 retries, a 1-second pause
// between attempts, each attempt bounded by a 5-second timeout). It is
// a network call and runs outside procMu (see handleEvent): holding
// the lock across the retry would stall the live loop and catch-up.
// The room cursor advances
// after the lookup (regardless of its outcome), so catch-up will not
// replay the message; a lost lookup loses the reply wake (at-most-once,
// documented). The bounded retry narrows the window.
func (d *daemon) lookupAuthor(ctx context.Context, roomID, messageID string) (string, bool, error) {
	const maxAttempts = 4
	var author string
	var ok bool
	var err error
	for attempt := 1; ; attempt++ {
		attemptCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		author, ok, err = d.hist.lookup(attemptCtx, roomID, messageID)
		cancel()
		if err == nil || attempt == maxAttempts {
			break
		}
		d.wait(time.Second)
	}
	if err != nil {
		log.Printf("daemon: history lookup for %s failed after %d attempts: %v", messageID, maxAttempts, err)
	}
	return author, ok, err
}

// sharedHit is one shared-mode watch hit ready for delivery.
type sharedHit struct {
	owner string
	env   Envelope
	cmd   []string
}

// handleSharedLocked preserves the local mention short-circuit unless
// the transport supplies a trigger or requests watch-only evaluation.
func (d *daemon) handleSharedLocked(ctx context.Context, ev LinkEvent, watches []store.Watch) []sharedHit {
	msg := ev.Msg
	evaluate := wake.Evaluate
	if ev.Wake != "" || ev.WatchOnly {
		evaluate = wake.EvaluateWatches
	}
	dec := evaluate(ctx, wake.In{
		Msg:     msg,
		Self:    d.cfg.Self,
		Peers:   d.wakePeers(ev),
		Watches: watches,
		Clock:   d.clock,
	})
	// Mention/reply/ambient decisions carry no watch hits here; only
	// watch fires are acted on.
	var out []sharedHit
	for _, hit := range dec.Watches {
		hitDec := wake.Decision{
			Wake:    true,
			Kind:    wake.KindWatch,
			Reason:  hit.Note,
			Watches: []wake.WatchHit{hit},
		}
		env := d.cfg.senderEnvelope(BuildEnvelope(hitDec, msg), msg.From, ev.FromBot, ev.Trust)
		env.ImageURL = ev.ImageURL
		out = append(out, sharedHit{owner: hit.Owner, env: env, cmd: d.ownerCommand(ctx, hit.Owner)})
	}
	for _, id := range dec.RemoveWatchIDs {
		if err := d.store.DeleteWatch(ctx, id); err != nil {
			log.Printf("daemon: delete watch %s: %v", id, err)
		} else {
			d.notifyTails()
		}
	}
	return out
}

// deliverShared delivers one shared-mode hit: the owner's callback when
// one is set, else the injected deliverer. A failure is logged and
// dropped (the transient run may be gone; at-most-once).
func (d *daemon) deliverShared(ctx context.Context, h sharedHit) {
	if len(h.cmd) > 0 {
		if err := (&execDeliverer{cmd: h.cmd}).Deliver(ctx, h.owner, h.env); err != nil {
			log.Printf("daemon: deliver watch wake to %s: %v", h.owner, err)
		}
		return
	}
	if err := d.dlv.Deliver(ctx, h.owner, h.env); err != nil {
		log.Printf("daemon: deliver watch wake to %s: %v", h.owner, err)
	}
}

// ownerCommand returns the shell-split delivery callback stored under
// "delivery:<owner>", or nil when the owner has none.
func (d *daemon) ownerCommand(ctx context.Context, owner string) []string {
	v, err := d.store.GetMeta(ctx, MetaDeliveryPrefix+owner)
	if err != nil {
		log.Printf("daemon: read delivery callback for %s: %v", owner, err)
		return nil
	}
	return SplitCommand(v)
}

func (d *daemon) eligibleWatch(ctx context.Context, w store.Watch) bool {
	if d.cfg.Mode == ModeShared {
		return len(d.ownerCommand(ctx, w.Owner)) > 0
	}
	return d.ownsWatch(w.Owner)
}

// ownsWatch reports whether this resident daemon should act on a watch
// with owner: watch.DefaultOwner (the default) and the daemon's own
// agent are kept; anything else belongs to a shared-mode transient with
// its own callback and must not be consumed here.
func (d *daemon) ownsWatch(owner string) bool {
	return owner == watch.DefaultOwner || owner == d.cfg.Agent
}

// expireDue delivers expiry envelopes for every due watch and deletes
// the watch: expiry is a wake the agent must see to re-arm. In resident
// mode the envelope routes through the durable queue under cfg.Agent
// (matching the message path) and foreign-owner watches are skipped; an
// enqueue failure skips the watch for this sweep. In shared mode owners
// without a delivery callback are skipped (the same rule as the message
// path), and a failed delivery keeps the watch so the expiry re-fires
// on the next sweep instead of being lost.
func (d *daemon) expireDue(ctx context.Context) {
	if err := d.store.PruneSeen(ctx, d.now()); err != nil {
		log.Printf("daemon: prune seen: %v", err)
	}
	due, err := d.store.DueWatches(ctx, d.now())
	if err != nil {
		log.Printf("daemon: list due watches: %v", err)
		return
	}
	for _, w := range due {
		if !d.eligibleWatch(ctx, w) {
			continue
		}
		env := ExpiryEnvelope(w)
		if d.cfg.Mode == ModeShared {
			// Shared mode delivers only to callback owners (the same
			// rule as the message path); a failed delivery keeps the
			// watch so the expiry re-fires on the next sweep instead
			// of being lost.
			cmd := d.ownerCommand(ctx, w.Owner)
			if len(cmd) == 0 {
				continue
			}
			if err := (&execDeliverer{cmd: cmd}).Deliver(ctx, w.Owner, env); err != nil {
				log.Printf("daemon: deliver expiry to %s: %v", w.Owner, err)
				continue
			}
		} else {
			payload, err := encodePayload(env)
			if err != nil {
				log.Printf("daemon: encode expiry: %v", err)
				continue
			}
			if _, err := d.store.EnqueueWake(ctx, store.Wake{Agent: d.cfg.Agent, Payload: payload}, d.now()); err != nil {
				log.Printf("daemon: enqueue expiry: %v", err)
				continue
			}
			d.flushQueue(ctx)
		}
		if err := d.store.DeleteWatch(ctx, w.ID); err != nil {
			log.Printf("daemon: delete expired watch %s: %v", w.ID, err)
		} else {
			d.notifyTails()
		}
	}
}

// roomWatches lists the store's unexpired watches for one room.
func (d *daemon) roomWatches(ctx context.Context, ev LinkEvent) ([]store.Watch, error) {
	ws, err := d.store.WatchesForRoom(ctx, ev.Msg.RoomID, d.now())
	if err != nil {
		if ev.Unordered {
			return nil, err
		}
		log.Printf("daemon: list watches for %s: %v", ev.Msg.RoomID, err)
		return nil, nil
	}
	eligible := ws[:0]
	for _, w := range ws {
		if d.eligibleWatch(ctx, w) {
			eligible = append(eligible, w)
		}
	}
	return eligible, nil
}

// encodePayload marshals an envelope for the wake queue so a drained
// wake keeps its from/image routing metadata.
func encodePayload(env Envelope) (string, error) {
	b, err := json.Marshal(env)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// decodePayload rebuilds an envelope from a queued payload; a legacy
// plain-text payload (or anything unparseable) degrades to a text-only
// envelope.
func decodePayload(payload string) Envelope {
	var env Envelope
	if err := json.Unmarshal([]byte(payload), &env); err == nil && env.Text != "" {
		return env
	}
	return Envelope{Text: payload}
}

// SplitCommand shell-splits a command string into words, honoring
// single- and double-quoted spans. An unterminated quote keeps the rest
// of the string as one word.
func SplitCommand(s string) []string {
	var out []string
	var cur strings.Builder
	inWord := false
	var quote rune
	for _, r := range s {
		switch {
		case quote != 0:
			if r == quote {
				quote = 0
			} else {
				cur.WriteRune(r)
			}
		case r == '\'' || r == '"':
			quote = r
			inWord = true
		case r == ' ' || r == '\t':
			if inWord {
				out = append(out, cur.String())
				cur.Reset()
				inWord = false
			}
		default:
			cur.WriteRune(r)
			inWord = true
		}
	}
	if inWord {
		out = append(out, cur.String())
	}
	return out
}
