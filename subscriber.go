package natslink

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
)

// SyncMode, assigned to SubscriberOptions.Workers, selects synchronous delivery (see that field).
const SyncMode = -1

// GoPerMessage, assigned to SubscriberOptions.Workers, selects go-per-message delivery (see that field).
const GoPerMessage = -2

// Handler is the subscription message callback.
//
// Concurrency and ordering contract: in worker-pool mode (the default) the
// callback is invoked concurrently by up to Workers goroutines, and processing
// order is not guaranteed to match publish order (several workers pull from the
// same queue), so shared state inside the callback needs its own
// synchronisation. In go-per-message mode the callback runs on detached
// goroutines with no upper bound on concurrency, and again without ordering.
// For strict ordering use Workers: 1 (ordered, delivery never blocks) or
// Workers: SyncMode (ordered, but blocks the NATS delivery goroutine).
// Under a mirrored subscription (NewMirroredSubscriber) the callback receives
// every copy from every endpoint; the ordering guarantees above hold only
// within a single endpoint, and copies from different endpoints interleave
// freely.
// Mirrored x SyncMode warning: the "serial and ordered" property of
// synchronous mode does not survive mirroring. Each of the M endpoints has its
// own NATS delivery goroutine, so the callback is invoked concurrently by M
// goroutines. A callback that relies on SyncMode serialisation to skip locking
// is a data race under mirroring and must be made concurrency-safe.
//
// In worker-pool and go-per-message modes the callback may do slow work. In
// synchronous mode it runs on the NATS delivery goroutine, and blocking for too
// long triggers slow-consumer drops (counted in SlowConsumers).
//
// msg.Data is memory allocated for that message alone (nats.go does not reuse
// its read buffer), so the callback may retain it after returning (store it,
// hand it to another goroutine) without a defensive copy.
type Handler func(msg *nats.Msg)

// SubscriberOptions configures one subscription connection.
type SubscriberOptions struct {
	Options

	Handler Handler // Required. Message callback (concurrency contract on the Handler type).

	// Gate is a callback admission check. When non-nil it is called once per
	// message at the delivery entry point; the message continues to Handler only
	// if it returns true, otherwise it is dropped on the spot and counted
	// (Stats.Gated). nil means always admit (the previous behaviour). Typical
	// use: a host that is not yet ready to process messages (still warming up,
	// still catching up on state) gates everything off, and admission resumes
	// automatically once it is ready, without rebuilding the subscription.
	//
	// Contract: Gate runs on the NATS delivery goroutine (under mirroring, on
	// each endpoint's own delivery goroutine, concurrently), so it must be
	// concurrency-safe and extremely cheap (an atomic read; a slow Gate blocks
	// delivery and triggers slow-consumer drops). The decision is made before
	// enqueue/dispatch: in worker-pool mode a message that was admitted and
	// queued, but not yet picked up by a worker when the gate closes, is still
	// delivered to the callback (queue residency window). Callers that need
	// strict point-in-time semantics must re-check inside Handler.
	Gate func() bool

	// Dedup, when non-nil, drops a message whose payload is byte-identical to
	// one the set has recorded recently (Stats.Deduped) before it is queued or
	// dispatched. It is a general byte-level filter for any subscriber: the
	// same set may be given to one subscriber, to several (identical payloads
	// on different subjects then collapse as well, e.g. one event published on
	// three feeds), or to every subscriber a process owns, and the host may
	// also call DedupSet.Seen directly on paths that do not go through a
	// Subscriber. The typical case is a mirrored subscription, where the M
	// endpoint copies of one message collapse into a single callback without
	// decoding and the first copy to arrive wins. nil means every message is
	// delivered (the previous behaviour).
	//
	// The check runs after Gate and before the dispatch mode, on the NATS
	// delivery goroutine: one hash of the payload (outside the set's lock) plus
	// a short locked map lookup. Messages with an empty payload bypass it.
	// Only byte-identical copies are collapsed; two messages carrying the same
	// content in different bytes are not duplicates to the set, so an
	// application that needs content-level deduplication keeps it. The window
	// is a capacity (and optionally an age), not a guarantee: a copy arriving
	// after the set has forgotten the first one is delivered again.
	Dedup *DedupSet

	// DedupKey, when non-nil, replaces the payload hash with a caller-computed
	// 64-bit key for the Dedup check (for example a hash already present in the
	// payload at a fixed offset, saving the hash of a large message). Returning
	// ok=false delivers the message without consulting the set. Requires Dedup;
	// runs on the delivery goroutine, so it must be cheap and concurrency-safe.
	DedupKey func(msg *nats.Msg) (key uint64, ok bool)

	// Workers is the worker-pool goroutine count (bounded concurrency), default 8.
	// The callback never blocks the NATS delivery goroutine; when the pool cannot
	// keep up, new messages are dropped and counted (Stats.Dropped, so backpressure
	// is visible), which avoids the goroutine explosion / OOM that go-per-message
	// suffers under backpressure.
	// Workers = SyncMode (-1) selects synchronous mode: no worker pool, the
	// callback runs directly on the NATS delivery goroutine. Lowest latency (one
	// queue hand-off saved) but only suitable for non-blocking, very light
	// processing (a callback with lock contention, IO or millisecond-scale compute
	// belongs in the worker pool).
	// Workers = GoPerMessage (-2) selects go-per-message mode: no worker pool, the
	// delivery goroutine spawns a new goroutine per message, with unbounded
	// concurrency. Suited to streams where most messages are light but a few do
	// heavy synchronous work and must not be dropped. A bounded pool on such mixed
	// traffic gets its workers filled by the heavy messages, head-of-line blocks
	// the light ones, and drops under bursts, while the throughput ceiling of such
	// callbacks is usually a downstream lock, so extra goroutines merely queue on
	// it. The cost (read before choosing it): this mode has no backpressure signal
	// at all (Dropped stays 0; the callback never blocks delivery, so
	// SlowConsumers hardly ever fires either), the goroutine count floats with
	// load, and the caller must know their upstream rate and downstream capacity.
	// Any other negative value is a configuration error (NewSubscriber returns an error).
	// A mirrored subscription shares one worker pool: Workers is the total
	// concurrency bound across endpoints, not multiplied per endpoint.
	Workers int
	// QueueSize is the worker-pool buffer length (backpressure bound), default 4096.
	// No negative-value semantics; <= 0 always means the default.
	// A mirrored subscription shares one queue.
	QueueSize int

	// QueueGroup, when non-empty, makes this a queue subscription: subscribers in
	// the same group load-balance and compete for messages (each message goes to
	// one member). Unset means broadcast: every Subscriber receives every message.
	// For replicated deployments leave it unset to process everything on every
	// replica, set it to share the load.
	// Under mirroring the queue-group semantics apply per endpoint: members of a
	// group compete only within one endpoint, and each endpoint still delivers
	// its own copy.
	QueueGroup string

	// NATS client subscription buffer limits (another layer of protection before
	// this package's callback). When exceeded the client drops messages and raises
	// ErrSlowConsumer (counted in Stats.SlowConsumers). Essentially only reached in
	// synchronous mode with a slow callback (or an extreme burst): in worker-pool
	// mode backpressure is governed by Workers/QueueSize, and these two normally
	// need no tuning. Under mirroring they apply per endpoint.
	PendingMsgLimit   int // 0 uses the nats default (512k messages); -1 means unlimited
	PendingBytesLimit int // 0 uses the nats default (64MB); -1 means unlimited
}

// Subscriber is a self-supervising subscription to a single topic. The plain
// constructor (NewSubscriber) holds one connection; the mirrored constructor
// (NewMirroredSubscriber) holds one connection per endpoint sharing a single
// worker pool and callback, and Handler receives every copy from every endpoint
// (deduplication is the consumer's job). Both constructors return the same type
// and are used identically apart from construction.
// Usage: NewSubscriber / NewMirroredSubscriber -> Start -> (Stats/IsConnected at
// any time; Pause/Resume to suspend and re-subscribe without disconnecting) -> Stop.
type Subscriber struct {
	links []*link // one self-supervising connection per endpoint; always 1 for the plain constructor
	topic string

	handler    Handler
	gate       func() bool // callback admission check, nil = always admit (see SubscriberOptions.Gate)
	dedup      *DedupSet   // byte-identical copy filter, nil = off (see SubscriberOptions.Dedup)
	dedupKey   func(*nats.Msg) (uint64, bool)
	deduped    atomic.Uint64 // copies dropped by dedup (Subscriber-wide, summed across endpoints under mirroring)
	gated      atomic.Uint64 // messages dropped by the gate (Subscriber-wide, summed across endpoints under mirroring)
	queueGroup string

	workers  int
	msgCh    chan *nats.Msg // non-nil means worker-pool mode; when nil, goPerMsg distinguishes the other two modes
	goPerMsg bool           // true means go-per-message mode (Workers = GoPerMessage)
	workerWG sync.WaitGroup // Stop blocks until every worker exits, so callbacks never race the caller's resource teardown

	done     chan struct{} // closed by Stop to end the shared worker pool (each link has its own done for its reporter goroutine)
	stopOnce sync.Once
	// lifecycleMu orders Start's worker registration against Stop's close of
	// done, so workerWG.Add never races workerWG.Wait; started makes Start
	// single-shot at the instance level (a second Start must not roll back the
	// first one's endpoints).
	lifecycleMu sync.Mutex
	started     bool
	dropped     atomic.Uint64 // worker-queue overflow drops (the queue is shared across endpoints, so is the counter)

	// Pause / Resume (see those methods; self-healing of partially failed
	// endpoints was added later). subMu serialises the three parties that read
	// and write the subscription handles: Pause / Resume and each link's setup
	// (initial connect and self-healing rebuild):
	//   - paused: whether currently paused; while paused, setup only records the
	//     connection and does not send SUB;
	//   - conns: each link's most recent successfully set-up connection (which may
	//     not yet have been swapped into link.conn by the rebuild; in the few
	//     microseconds before the swap, Resume can only obtain it from here, and
	//     reading link.Conn() would return the dead old connection and leave the
	//     new one unsubscribed);
	//   - subs: each link's currently live subscription handle (empty while paused);
	//   - healing: whether the reconcile goroutine is running (see reconcileLocked / heal);
	//   - rejections: consecutive server-side rejections of each link's SUB on
	//     its current connection (permissions violation), reset when the link
	//     sets up a new connection. It seeds the healer's retry wait so a
	//     persistently denied subject is retried on the rebuild backoff
	//     schedule (2s doubling to 30s) rather than every 2s;
	//   - gen: per link, bumped on every handle install / removal; a probe
	//     (see probe) acts only if the generation it observed is unchanged.
	subMu      sync.Mutex
	paused     bool
	conns      map[*link]*nats.Conn
	subs       map[*link]*nats.Subscription
	healing    bool
	rejections map[*link]int
	gen        map[*link]uint64
	pauses     atomic.Uint64 // number of successful Pause transitions (Stats.Pauses)

	// Test hooks: when non-nil they are called before the real SUB / UNSUB and a
	// non-nil return is treated as that call failing. Read only on the control
	// plane (under subMu), always nil in production; tests set them while holding subMu.
	testSubscribeErr func() error
	// testProbe, when set, replaces the network probe (see probeConn); and
	// testBeforeProbeApply, when set, runs between a probe's network phase
	// and its apply phase (hooks for the rejection tests, no server needed).
	testProbe            func(conn *nats.Conn) probeVerdict
	testBeforeProbeApply func()
	testUnsubscribeErr   func() error

	pendingMsgLimit   int
	pendingBytesLimit int
}

// NewSubscriber creates a subscription connection (not yet connected; call Start).
func NewSubscriber(o SubscriberOptions) (*Subscriber, error) {
	return newSubscriber([]string{o.Options.URL}, o, false)
}

// newSubscriber is the shared assembly line behind NewSubscriber and
// NewMirroredSubscriber: each element of urls becomes one link, and all links
// share the worker pool, callback and counters.
// When mirrored, every connection name gets an -e<i> suffix (symmetric with the
// mirrored publisher pool, even for a single element); the plain constructor
// keeps the original naming (backwards compatible).
func newSubscriber(urls []string, o SubscriberOptions, mirrored bool) (*Subscriber, error) {
	if o.Handler == nil {
		return nil, errors.New("natslink: SubscriberOptions.Handler is required")
	}

	if o.DedupKey != nil && o.Dedup == nil {
		return nil, errors.New("natslink: SubscriberOptions.DedupKey requires Dedup")
	}

	s := &Subscriber{
		handler:           o.Handler,
		gate:              o.Gate,
		dedup:             o.Dedup,
		dedupKey:          o.DedupKey,
		queueGroup:        o.QueueGroup,
		done:              make(chan struct{}),
		pendingMsgLimit:   o.PendingMsgLimit,
		pendingBytesLimit: o.PendingBytesLimit,
		conns:             make(map[*link]*nats.Conn),
		subs:              make(map[*link]*nats.Subscription),
		rejections:        make(map[*link]int),
		gen:               make(map[*link]uint64),
	}
	switch {
	case o.Workers >= 0: // worker-pool mode (0 = default size)
		s.workers = o.Workers
		if s.workers == 0 {
			s.workers = defaultWorkers
		}
		queueSize := o.QueueSize
		if queueSize <= 0 {
			queueSize = defaultQueueSize
		}
		s.msgCh = make(chan *nats.Msg, queueSize)
	case o.Workers == SyncMode: // synchronous mode: no queue, no workers, dispatch calls the handler directly
	case o.Workers == GoPerMessage:
		s.goPerMsg = true
	default:
		return nil, fmt.Errorf("natslink: invalid Workers %d (valid: >=0, SyncMode, GoPerMessage)", o.Workers)
	}

	base := o.Options.Name
	for i, u := range urls {
		eo := o.Options
		eo.URL = u
		if mirrored {
			eo.Name = mirrorEndpointName(base, "sub", o.Options.Topic, i)
		}
		opts, err := eo.normalize("sub")
		if err != nil {
			return nil, err
		}
		l := &link{}
		l.init(opts, "sub")
		l.setup = func(conn *nats.Conn) error { return s.subscribeConn(l, conn) }
		l.onSubRejected = func(conn *nats.Conn, err error) { s.onSubscriptionRejected(l, conn, err) }
		// Let each link's built-in status report (and link-level snapshot) reflect
		// the real subscription-side backpressure: queue depth and overflow drops
		// are Subscriber-wide values, so under mirroring every endpoint reports the same ones.
		l.statsHook = s.injectSharedStats
		s.links = append(s.links, l)
	}
	s.topic = s.links[0].o.Topic
	return s, nil
}

// Start opens every endpoint connection and subscribes. A temporarily
// unreachable server is not an error (it retries in the background until
// connected, and the subscription takes effect with the connection). An error
// from any endpoint (essentially only configuration errors such as a bad URL or
// topic, which should be treated as fatal) rolls back the endpoints already started.
//
// The worker pool is started before any endpoint is dialled, so an endpoint
// that connects early never delivers into a queue nobody drains while another
// endpoint is still dialling; endpoints are dialled with bounded concurrency
// (maxConcurrentDials), so startup takes the slowest batch, not the sum.
func (s *Subscriber) Start() error {
	s.lifecycleMu.Lock()
	select {
	case <-s.done:
		s.lifecycleMu.Unlock()
		return ErrStopped
	default:
	}
	if s.started {
		s.lifecycleMu.Unlock()
		return ErrAlreadyStarted
	}
	s.started = true
	for i := 0; i < s.workers; i++ {
		s.workerWG.Add(1)
		go s.worker()
	}
	s.lifecycleMu.Unlock()

	if err := startAll(s.links, (*link).start, func(l *link) { l.stop(false) }); err != nil {
		s.Stop() // ends the workers; every endpoint has already been stopped or never started
		return err
	}
	return nil
}

// MustStart is Start but panics on failure.
//
// Note: MustStart succeeding does not mean connected (it succeeds even when the
// server is unreachable; retries continue in the background). For fail-fast
// "die if it cannot connect" semantics at startup, call MustProbe first (the
// standard pattern is in the Probe documentation; for the mirrored constructor
// probe each endpoint URL separately).
func (s *Subscriber) MustStart() {
	if err := s.Start(); err != nil {
		panic(err)
	}
}

// Stop closes every endpoint connection, ends the worker goroutines, and blocks
// until all in-flight callbacks have returned. After Stop returns it is safe to
// release the resources the callback depends on (DB handles, channels, ...)
// without racing a straggling callback.
// Bounded promise: closing a single endpoint connection waits at most stopGrace
// (5s); if the peer is wedged the wait is abandoned and the close continues in
// the background (see link.stop), so in extreme cases the connection may not be
// fully closed when Stop returns. The GoPerMessage/SyncMode dispatch carries a
// done gate, so no new callbacks start after Stop (apart from the single-message
// race window with a callback already in flight).
// Callbacks must therefore terminate normally; a permanently blocked callback
// wedges Stop. Messages still queued and not yet picked up are discarded.
// The wait guarantee covers worker-pool mode only: in synchronous mode
// (SyncMode) the callback runs on the NATS delivery goroutine, and in
// go-per-message mode (GoPerMessage) on detached goroutines, and Stop waits for
// neither. A go-per-message user that wants to release callback resources after
// Stop must confirm for itself that in-flight callbacks have finished (or shut
// down in reverse dependency order so that the dependency outlives this subscription).
// Stop is idempotent and safe to call repeatedly; the instance is not reusable afterwards.
func (s *Subscriber) Stop() {
	s.lifecycleMu.Lock()
	s.stopOnce.Do(func() { close(s.done) })
	s.lifecycleMu.Unlock()
	// Close the endpoint connections in parallel (each blocks at most stopGrace, see link.stop).
	var wg sync.WaitGroup
	for _, l := range s.links {
		wg.Add(1)
		go func(l *link) {
			defer wg.Done()
			l.stop(false)
		}(l)
	}
	wg.Wait()
	s.workerWG.Wait()
}

// Endpoints returns the endpoint count (len(urls) for the mirrored constructor, always 1 for the plain one).
func (s *Subscriber) Endpoints() int { return len(s.links) }

// Topic returns the topic this subscription is bound to.
func (s *Subscriber) Topic() string { return s.topic }

// IsConnected reports whether every endpoint is connected (false while
// RECONNECTING or inside a rebuild window).
// Under mirroring any endpoint being down yields false: endpoint degradation
// must be visible (the race has degraded to a single path).
func (s *Subscriber) IsConnected() bool {
	for _, l := range s.links {
		if !l.IsConnected() {
			return false
		}
	}
	return len(s.links) > 0
}

// WaitConnected blocks until every endpoint connection is ready; on timeout it
// returns the error of the first endpoint that was not ready.
// Usage and caveats are in the link.WaitConnected / Probe documentation.
func (s *Subscriber) WaitConnected(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for _, l := range s.links {
		if err := l.WaitConnected(max(time.Until(deadline), 0)); err != nil {
			return err
		}
	}
	return nil
}

// Conn returns the first endpoint's underlying connection, which may be nil
// during a rebuild window.
// Escape hatch only (e.g. Request-Reply); under mirroring it exposes only the
// endpoint for the first url.
func (s *Subscriber) Conn() *nats.Conn {
	return s.links[0].Conn()
}

// EndpointStats returns a statistics snapshot per endpoint in urls order
// (always one entry for the plain constructor). Use it to attribute which
// endpoint is degraded when a mirrored subscriber's merged Stats().Connected
// reports false.
func (s *Subscriber) EndpointStats() []Stats {
	out := make([]Stats, 0, len(s.links))
	for _, l := range s.links {
		out = append(out, l.Stats())
	}
	return out
}

// Stats returns a statistics snapshot merged across endpoints; safe to call
// concurrently at any time. Merge rules:
//   - Name is the first endpoint's connection name (plain constructor: the
//     connection name itself);
//   - Connected is true only when every endpoint is connected (endpoint
//     degradation shows up immediately as not connected, so a host's "degraded"
//     alert covers it for free); Server/Cluster come from the first connected
//     endpoint (if any), while Status reflects the first disconnected endpoint
//     when degraded (!Connected) so Connected=false never reports "CONNECTED";
//   - counters (Reconnects/Rebuilds/In*/Out*/SlowConsumers) are summed across endpoints;
//   - Dropped is the worker-queue overflow count (the queue is shared, so it is
//     a single value anyway). Note that under mirroring each message has M
//     copies, each taking one queue slot, so under overload Dropped counts
//     copies (roughly M times amplified); content is lost only when every copy
//     of a message is dropped, so divide by the multiplier before panicking
//     about Dropped > 0;
//   - for the plain (single-endpoint) constructor every field matches the previous behaviour.
func (s *Subscriber) Stats() Stats {
	paused, diverged := s.subState()
	out := Stats{Status: "no-conn", Dropped: s.dropped.Load(), Gated: s.gated.Load(), Deduped: s.deduped.Load(), Paused: paused, Pauses: s.pauses.Load(), Diverged: diverged}
	// Only the connection-level fields of each link are read below (rawStats):
	// the shared fields were computed once above, and running subState once per
	// link through the stats hook would scan the endpoints N extra times.
	if len(s.links) > 0 {
		out.Name = s.links[0].o.Name
		out.Running = s.links[0].running.Load()
	}
	allConnected := len(s.links) > 0
	connectedStatus := "no-conn"
	disconnectedStatus := "no-conn"
	haveDisconnectedStatus := false
	for _, l := range s.links {
		st := l.rawStats()
		if st.Connected {
			if !out.Connected {
				out.Connected = true
				connectedStatus = st.Status
				out.Server, out.Cluster = st.Server, st.Cluster
			}
		} else {
			allConnected = false
			if !haveDisconnectedStatus {
				haveDisconnectedStatus = true
				disconnectedStatus = st.Status
			}
		}
		out.Reconnects += st.Reconnects
		out.Rebuilds += st.Rebuilds
		out.InMsgs += st.InMsgs
		out.OutMsgs += st.OutMsgs
		out.InBytes += st.InBytes
		out.OutBytes += st.OutBytes
		out.SlowConsumers += st.SlowConsumers
	}
	out.Connected = out.Connected && allConnected
	if out.Connected {
		out.Status = connectedStatus
	} else {
		out.Status = disconnectedStatus
	}
	if s.msgCh != nil {
		out.QueueLen = len(s.msgCh)
		out.QueueCap = cap(s.msgCh)
	}
	return out
}

// injectSharedStats copies the Subscriber-wide shared fields into a link-level
// snapshot. The built-in status report goes through link.Stats(); without this
// step the report would print dropped=0 and omit the queue fields while
// messages were being dropped under overload (a regression caught in review,
// now pinned by TestSubscriberLinkReportIncludesSharedStats).
func (s *Subscriber) injectSharedStats(st *Stats) {
	st.Dropped = s.dropped.Load()
	st.Gated = s.gated.Load()
	st.Deduped = s.deduped.Load()
	st.Paused, st.Diverged = s.subState()
	st.Pauses = s.pauses.Load()
	if s.msgCh != nil {
		st.QueueLen = len(s.msgCh)
		st.QueueCap = cap(s.msgCh)
	}
}

// subscribeConn completes the subscription on each new connection (initial
// connect or self-healing rebuild).
// Under mirroring each endpoint's connection goes through it separately, all
// subscribing to the same topic with the same dispatch.
// While paused (see Pause) it only records the connection and sends no SUB: the
// connection is still swapped in and kept alive, and Resume subscribes it later.
func (s *Subscriber) subscribeConn(l *link, conn *nats.Conn) error {
	s.subMu.Lock()
	defer s.subMu.Unlock()
	s.conns[l] = conn
	l.hadRejections.Store(false)
	delete(s.rejections, l) // a new connection starts with a clean rejection history
	// The old connection's subscription dies with the old connection (the rebuild
	// discards it after the swap), so drop the record first lest Pause call
	// Unsubscribe on a dead connection.
	s.clearSub(l)
	if s.paused {
		return nil
	}
	sub, err := s.subscribe(l, conn)
	if err != nil {
		return err
	}
	s.setSub(l, sub)
	return nil
}

// noteRejection records one more consecutive rejection of l's SUB on its
// current connection and makes sure the healer is running (unless paused, in
// which case Resume re-subscribes). Caller holds subMu.
func (s *Subscriber) noteRejection(l *link, err error) {
	s.rejections[l]++
	l.hadRejections.Store(true)
	wait := rejectionBackoff(s.rejections[l])
	l.o.Logger.Warn("[natslink] subscription rejected by server, retrying",
		"client", l.o.Name, "topic", l.o.Topic, "rejections", s.rejections[l], "next_wait", wait, "err", err)
	if !s.paused && !s.healing {
		s.healing = true
		go s.heal(wait)
	}
}

func (s *Subscriber) clearRejections(l *link) {
	s.subMu.Lock()
	delete(s.rejections, l)
	s.subMu.Unlock()
}

// setSub / clearSub are the only writers of the handle map; each bumps the
// link's generation so an in-flight probe sees the change. Caller holds subMu.
func (s *Subscriber) setSub(l *link, sub *nats.Subscription) {
	s.subs[l] = sub
	s.gen[l]++
}

func (s *Subscriber) clearSub(l *link) {
	delete(s.subs, l)
	s.gen[l]++
}

// subscribe sends the SUB for this topic on conn and applies the client buffer limits. Caller holds subMu.
func (s *Subscriber) subscribe(l *link, conn *nats.Conn) (*nats.Subscription, error) {
	var (
		sub *nats.Subscription
		err error
	)
	if s.testSubscribeErr != nil {
		if err := s.testSubscribeErr(); err != nil {
			return nil, err
		}
	}
	cb := s.dispatchFor(l)
	if s.queueGroup != "" {
		sub, err = conn.QueueSubscribe(s.topic, s.queueGroup, cb)
	} else {
		sub, err = conn.Subscribe(s.topic, cb)
	}
	if err != nil {
		return nil, err
	}

	if s.pendingMsgLimit != 0 || s.pendingBytesLimit != 0 {
		msgLimit, bytesLimit := s.pendingMsgLimit, s.pendingBytesLimit
		if msgLimit == 0 {
			msgLimit = nats.DefaultSubPendingMsgsLimit
		}
		if bytesLimit == 0 {
			bytesLimit = nats.DefaultSubPendingBytesLimit
		}
		if err := sub.SetPendingLimits(msgLimit, bytesLimit); err != nil {
			_ = sub.Unsubscribe()
			return nil, err
		}
	}
	return sub, nil
}

// Pause suspends the subscription while keeping the connections open: it sends
// UNSUB on each endpoint's current connection, after which the server stops
// delivering this topic to the connection. Interest is withdrawn hop by hop
// along leaf and route links, so upstream NATS servers stop forwarding the
// stream to this node as well: the saving is real bandwidth, not a local
// discard (contrast Gate, which drops at the delivery entry point while the
// bytes still arrive on the NIC). Typical use: a host that knows it will not
// need this stream for a long stretch. The connection itself, heartbeats,
// automatic reconnect and self-healing rebuilds all continue, and
// Stats.Connected is unaffected; meanwhile Stats.Paused is true and Stats.Pauses
// is incremented once.
//
// Semantics and edges:
//   - Idempotent: calling it while already paused returns nil. After Stop it returns ErrStopped.
//   - A self-healing rebuild during the pause still swaps in the new connection,
//     it just does not subscribe on it; a nats.go automatic reconnect
//     (RECONNECTING -> CONNECTED) replays only the subscriptions still on the
//     books, so an UNSUBed one does not come back. Neither path needs caller intervention.
//   - Messages already in flight before the UNSUB still arrive and are delivered
//     (the server takes a moment to process the UNSUB), and in worker-pool mode
//     messages already queued but not yet consumed are still delivered to the
//     callback; callers that need strict point-in-time semantics must re-check
//     inside Handler (the same rule as Gate's queue residency window).
//   - An endpoint inside a rebuild window (connection permanently closed, new one
//     not yet swapped in) has nothing to do and is not an error: the new
//     connection is handled as paused when it is swapped in.
//   - The returned error is the join (errors.Join) of per-endpoint Unsubscribe
//     failures; "connection already closed" and "handle already invalid", both
//     meaning there was no subscription to begin with, are not counted as errors.
//   - When an endpoint's UNSUB fails, its handle stays on the books and the
//     paused state still takes effect; the package's reconcile goroutine retries
//     with backoff until the UNSUB succeeds (or the connection closes and the
//     rebuild takes over), logging
//     "[natslink] unsubscribe retried after failed pause"; until it converges
//     Stats.Diverged > 0. The caller does not need to retry.
//
// Unsubscribe takes the underlying connection lock and can block up to
// flusherTimeout (5s) if the peer is wedged; do not call it synchronously on a
// latency-sensitive path.
func (s *Subscriber) Pause() error {
	s.subMu.Lock()
	defer s.subMu.Unlock()
	select {
	case <-s.done:
		return ErrStopped
	default:
	}
	if s.paused {
		return nil
	}
	s.paused = true
	s.pauses.Add(1)
	return s.reconcileAndHealLocked()
}

// Resume re-subscribes: it sends SUB again on each endpoint's most recently
// set-up connection, after which messages flow to the same Handler / worker
// pool. Idempotent: returns nil when not paused; returns ErrStopped after Stop.
//
// An endpoint whose connection is permanently closed (inside a rebuild window)
// is skipped: the setup of the rebuilt connection subscribes it as "not paused",
// so the caller need not retry. A connection in RECONNECTING has its SUB queued
// by nats.go and applied on reconnect, which is likewise not an error. The
// returned error is the join of per-endpoint subscribe failures; when one
// endpoint fails the others still resume and the paused state is already
// cleared (Stats.Paused is false). The failed endpoint is retried with backoff
// by the package's reconcile goroutine until its SUB succeeds (before that
// existed, an endpoint whose connection stayed healthy and never rebuilt would
// remain unsubscribed forever), logging
// "[natslink] subscribe retried after failed resume"; until it converges
// Stats.Diverged > 0. The caller does not need to retry.
func (s *Subscriber) Resume() error {
	s.subMu.Lock()
	defer s.subMu.Unlock()
	select {
	case <-s.done:
		return ErrStopped
	default:
	}
	if !s.paused {
		return nil
	}
	s.paused = false
	return s.reconcileAndHealLocked()
}

// reconcileAndHealLocked runs one reconcile pass and starts the heal goroutine
// if any endpoint is left unaligned. Caller holds subMu.
func (s *Subscriber) reconcileAndHealLocked() error {
	errs, failed := s.reconcileLocked(false)
	if len(failed) > 0 && !s.healing {
		s.healing = true
		go s.heal(rebuildBackoff)
	}
	return errors.Join(errs...)
}

// probeVerdict is the outcome of asking the server whether this subscriber's
// subject is currently permitted on a connection.
type probeVerdict int

const (
	probeInconclusive probeVerdict = iota // not connected, or the round trip failed
	probeAccepted
	probeRejected
)

// onSubscriptionRejected is the link's async-error hook for a server-side
// rejection of this subscription (see isSubscriptionRejection). A local
// Subscribe succeeds before the server has said anything, so a recorded
// handle proves nothing: the server's -ERR arrives later, nats.go never
// retries the SUB, and without this the connection would stay healthy while
// receiving nothing forever (an ACL repaired by a config reload never takes
// effect). The callback is only a trigger, never evidence: it carries no
// subscription identity, and nats.go's async-callback queue can deliver it
// arbitrarily late, after the handle it concerned has been replaced. What it
// triggers is a probe of the link's current state (see probe), which decides
// from the server's answer now. Probes per link are coalesced.
func (s *Subscriber) onSubscriptionRejected(l *link, conn *nats.Conn, err error) {
	if !s.rejectionMatches(err) {
		return
	}
	if !l.probing.CompareAndSwap(false, true) {
		return
	}
	go s.probe(l, conn)
}

// probe decides whether l's subject is permitted on conn right now and acts
// on the current handle accordingly:
//   - rejected: the current handle (if any) is dropped and unsubscribed
//     locally (nats.go would otherwise replay the rejected SUB on reconnect),
//     Stats.Diverged shows the endpoint as unaligned, and the healer re-sends
//     the SUB on the rebuild backoff schedule seeded by the number of
//     consecutive rejections;
//   - accepted: nothing; the error that triggered the probe was stale (it
//     predated the current handle), which is the normal outcome after an ACL
//     is repaired or a subscription is replaced;
//   - inconclusive: nothing; the connection is not up, and the SUB is replayed
//     (and, if still denied, rejected again) when it comes back.
//
// The network round trip runs without subMu, so a stalled peer delays only
// this endpoint; the result is applied only if the link's connection and
// handle generation are unchanged since the probe started.
func (s *Subscriber) probe(l *link, conn *nats.Conn) {
	defer l.probing.Store(false)
	s.subMu.Lock()
	ok := s.conns[l] == conn && !s.paused
	gen := s.gen[l]
	s.subMu.Unlock()
	if !ok {
		return
	}
	var verdict probeVerdict
	if s.testProbe != nil {
		verdict = s.testProbe(conn)
	} else {
		verdict = s.probeConn(conn)
	}
	if s.testBeforeProbeApply != nil {
		s.testBeforeProbeApply()
	}
	if verdict != probeRejected {
		return
	}
	s.subMu.Lock()
	defer s.subMu.Unlock()
	select {
	case <-s.done:
		return
	default:
	}
	if s.conns[l] != conn || s.paused || s.gen[l] != gen {
		return // replaced or paused meanwhile: the verdict is about an older state
	}
	if sub, ok := s.subs[l]; ok {
		s.clearSub(l)
		_ = sub.Unsubscribe()
	}
	s.noteRejection(l, errors.New("subject denied on this connection (probe)"))
}

// probeConn asks the server whether this subscriber's subject is permitted
// on conn: a temporary subscription on the same subject with a discarding
// handler, one flush round trip, and the connection's LastError before and
// after. The server answers a rejected SUB with -ERR before the PONG, and
// nats.go records that error on the connection synchronously on its read
// loop (before it queues any callback), so a new rejection naming this
// subject between the two readings is the verdict for the probe itself,
// independent of how late the async callbacks run. The probe never joins the
// subscriber's queue group (a queue member would take messages from the real
// handle), so a permission granted only to that queue group shows as a
// rejection here; that is accepted as a spurious re-subscribe.
func (s *Subscriber) probeConn(conn *nats.Conn) probeVerdict {
	if conn.Status() != nats.CONNECTED {
		return probeInconclusive
	}
	before := conn.LastError()
	sub, err := conn.Subscribe(s.topic, func(*nats.Msg) {})
	if err != nil {
		return probeInconclusive
	}
	defer func() { _ = sub.Unsubscribe() }()
	if err := conn.FlushTimeout(flusherTimeout); err != nil {
		return probeInconclusive
	}
	after := conn.LastError()
	if after != before && isSubscriptionRejection(after) && s.probeRejectionMatches(after) {
		return probeRejected
	}
	return probeAccepted
}

// probeRejectionMatches reports whether a permissions violation answers
// probeConn's temporary non-queue subscription on s.topic. Because probeConn
// never joins s.queueGroup (to avoid stealing messages from the real handle),
// the server's error for a rejected probe names s.topic with no queue group.
func (s *Subscriber) probeRejectionMatches(err error) bool {
	subject, ok := quotedToken(rejectedSubjectRe, err.Error())
	if !ok || subject != s.topic {
		return false
	}
	_, hasQueue := quotedToken(rejectedQueueRe, err.Error())
	return !hasQueue
}

// rejectionMatches reports whether a permissions violation concerns this
// subscriber: it must name this subject and queue group. The server formats
// both names with Go's %q, so the quoted tokens are decoded before comparing
// (a subject containing a backslash or a quote otherwise never matches its
// own rejection).
func (s *Subscriber) rejectionMatches(err error) bool {
	subject, ok := quotedToken(rejectedSubjectRe, err.Error())
	if !ok || subject != s.topic {
		return false
	}
	queue, ok := quotedToken(rejectedQueueRe, err.Error())
	if !ok {
		queue = ""
	}
	return queue == s.queueGroup
}

// quotedToken extracts and unquotes the Go-quoted token captured by re.
func quotedToken(re *regexp.Regexp, text string) (string, bool) {
	m := re.FindStringSubmatch(text)
	if len(m) < 2 {
		return "", false
	}
	v, err := strconv.Unquote(m[1])
	if err != nil {
		return "", false
	}
	return v, true
}

// The server's permission error text, as nats.go passes it through:
// `Permissions Violation for Subscription to "subject" using queue "q"`,
// with both names %q-quoted (escapes included).
var (
	rejectedSubjectRe = regexp.MustCompile(`Subscription to ("(?:[^"\\]|\\.)*")`)
	rejectedQueueRe   = regexp.MustCompile(`using queue ("(?:[^"\\]|\\.)*")`)
)

// rejectionBackoff is the healer's first wait after the n-th consecutive
// rejection on a connection: the rebuild schedule, 2s doubling to 30s.
func rejectionBackoff(n int) time.Duration {
	d := rebuildBackoff
	for i := 1; i < n && d < rebuildBackoffMax; i++ {
		d *= 2
	}
	return min(d, rebuildBackoffMax)
}

// reconcileLocked aligns each endpoint's subscription handle with the current
// paused state. Caller holds subMu:
//   - not paused: a live connection (conns[l] non-nil and not closed) without a handle -> SUB;
//   - paused: a handle still present -> UNSUB; the record is removed only on
//     success or on "connection closed / handle invalid"; any other failure
//     (under nats.go 1.53.1 only ErrConnectionDraining) keeps the handle for the next retry.
//
// Endpoints whose connection is nil or closed belong to the rebuild (the new
// connection's setup applies the paused state of that moment and resets the
// endpoint's records), so they are skipped and not counted as unaligned. retry
// is true when called from the heal goroutine, in which case each endpoint that
// converges logs one line. Returns this pass's per-endpoint failures (errs[i]
// corresponds to failed[i], the endpoints still unaligned).
func (s *Subscriber) reconcileLocked(retry bool) (errs []error, failed []*link) {
	for _, l := range s.links {
		if s.paused {
			sub, ok := s.subs[l]
			if !ok {
				continue
			}
			err := s.unsubscribe(sub)
			if err != nil && !errors.Is(err, nats.ErrConnectionClosed) && !errors.Is(err, nats.ErrBadSubscription) {
				errs = append(errs, fmt.Errorf("natslink: %s pause unsubscribe: %w", l.o.Name, redactError(l.o.URL, err)))
				failed = append(failed, l)
				continue
			}
			s.clearSub(l)
			if retry {
				l.o.Logger.Info("[natslink] unsubscribe retried after failed pause", "client", l.o.Name, "topic", l.o.Topic)
			}
			continue
		}
		conn := s.conns[l]
		if conn == nil || conn.IsClosed() {
			continue // rebuild window: the new connection's setup subscribes
		}
		if _, ok := s.subs[l]; ok {
			continue
		}
		sub, err := s.subscribe(l, conn)
		if err != nil {
			if errors.Is(err, nats.ErrConnectionClosed) {
				continue // connection closed mid-SUB: likewise the rebuild's job
			}
			errs = append(errs, fmt.Errorf("natslink: %s resume subscribe: %w", l.o.Name, redactError(l.o.URL, err)))
			failed = append(failed, l)
			continue
		}
		s.setSub(l, sub)
		if retry && s.rejections[l] == 0 {
			l.o.Logger.Info("[natslink] subscribe retried after failed resume", "client", l.o.Name, "topic", l.o.Topic)
		}
	}
	return errs, failed
}

// unsubscribe removes one subscription handle (with test hook). Caller holds subMu.
func (s *Subscriber) unsubscribe(sub *nats.Subscription) error {
	if s.testUnsubscribeErr != nil {
		if err := s.testUnsubscribeErr(); err != nil {
			return err
		}
	}
	return sub.Unsubscribe()
}

// heal is the reconcile goroutine, started only when Pause / Resume leaves an
// endpoint unaligned (single flight: the healing flag is maintained under
// subMu). It reruns reconcileLocked on the rebuild backoff schedule (starting at
// 2s, doubling, capped at 30s), each pass aligning to the paused state of that
// moment, so Pause / Resume flapping in the meantime only converges towards the
// latest state; it exits once everything is aligned or after Stop. Rate
// limiting is the backoff itself: each failed retry logs one Warn per failed endpoint.
//
// Locking: the same as Pause / Resume / setup, holding subMu across the SUB /
// UNSUB (both take the underlying connection lock and can block up to
// flusherTimeout 5s each if the peer is wedged; with N mirrored endpoints the
// worst case is N x 5s). While a heal pass runs, the host's Pause / Resume, the
// rebuild's setup and Stats() queue behind it. The "SUB outside the lock, then
// write back and re-verify under the lock" alternative was deliberately
// rejected: Pause / Resume / setup already hold the lock this way, heal only
// runs occasionally with backoff after a failure, and splitting the lock would
// buy nothing but one more path with different semantics plus compensation
// logic for "state flipped while unlocked -> tear down the subscription just
// created"; the risk outweighs the benefit.
func (s *Subscriber) heal(initial time.Duration) {
	backoff := initial
	timer := time.NewTimer(backoff)
	defer timer.Stop()
	for {
		select {
		case <-s.done:
			s.subMu.Lock()
			s.healing = false
			s.subMu.Unlock()
			return
		case <-timer.C:
		}
		s.subMu.Lock()
		select {
		case <-s.done:
			s.healing = false
			s.subMu.Unlock()
			return
		default:
		}
		errs, failed := s.reconcileLocked(true)
		if len(failed) == 0 {
			s.healing = false
			s.subMu.Unlock()
			return
		}
		paused := s.paused
		s.subMu.Unlock()

		backoff = min(backoff*2, rebuildBackoffMax)
		// One line per failed endpoint: under mirroring only the client field identifies which endpoint.
		for i, l := range failed {
			l.o.Logger.Warn("[natslink] subscription reconcile failed, retrying",
				"client", l.o.Name, "topic", l.o.Topic, "paused", paused,
				"next_wait", backoff, "err", errs[i])
		}
		timer.Reset(backoff)
	}
}

// subState reads the paused state and the unaligned endpoint count in one subMu
// critical section (the Stats.Diverged definition, see reconcileLocked: only
// endpoints with a live connection count; endpoints inside a rebuild window do not).
//
// Only the subscriber's own state is read under subMu; the per-connection
// IsClosed check happens after the lock is released, because it takes the
// nats.go connection lock, which a stalled write or a reconnect handshake on
// that endpoint can hold for seconds. Holding subMu across it would let a
// Stats scrape on one stalled endpoint block another endpoint's rebuild setup.
func (s *Subscriber) subState() (paused bool, diverged int) {
	type candidate struct {
		conn      *nats.Conn
		unaligned bool
	}
	var candsBuf [8]candidate
	cands := candsBuf[:0]
	s.subMu.Lock()
	paused = s.paused
	for _, l := range s.links {
		if conn := s.conns[l]; conn != nil {
			_, subscribed := s.subs[l]
			cands = append(cands, candidate{conn: conn, unaligned: subscribed == paused})
		}
	}
	s.subMu.Unlock()
	for _, c := range cands {
		if c.unaligned && !c.conn.IsClosed() {
			diverged++
		}
	}
	return paused, diverged
}

// IsPaused reports whether the subscription is currently paused (between Pause and Resume).
func (s *Subscriber) IsPaused() bool {
	s.subMu.Lock()
	defer s.subMu.Unlock()
	return s.paused
}

// dispatchFor binds an endpoint's rejection-reset latch to dispatch.
func (s *Subscriber) dispatchFor(l *link) nats.MsgHandler {
	return func(msg *nats.Msg) {
		if l.hadRejections.Load() && l.hadRejections.CompareAndSwap(true, false) {
			s.clearRejections(l)
		}
		s.dispatch(msg)
	}
}

// dispatch runs on the NATS delivery goroutine (under mirroring each endpoint
// has its own delivery goroutine sharing this method). In worker-pool mode it
// only does a non-blocking enqueue, never blocking the delivery goroutine, and
// drops with a count when the queue is full (visible backpressure); in
// go-per-message mode it only spawns one goroutine (microseconds, likewise
// non-blocking); in synchronous mode it calls the handler directly.
// The Gate is evaluated first, identically in all three modes: a gated-off
// message is not queued, spawns no goroutine and is not delivered, only counted
// (Stats.Gated). The DedupSet comes second, so a duplicate copy takes no queue
// slot and spawns no goroutine either (Stats.Deduped).
func (s *Subscriber) dispatch(msg *nats.Msg) {
	if s.gate != nil && !s.gate() {
		s.gated.Add(1)
		return
	}
	if s.dedup != nil && s.isDuplicate(msg) {
		s.deduped.Add(1)
		return
	}
	switch {
	case s.msgCh != nil:
		select {
		case s.msgCh <- msg:
		default:
			s.dropped.Add(1)
		}
	case s.goPerMsg:
		// Late deliveries arriving after Stop must not start new callbacks: inside
		// the abandoned-close window (stopGrace exceeded) the connection may still
		// be delivering, or doReconnect may even have revived the subscription, and
		// without this gate a detached callback could run after the host has
		// released the resources it depends on. Worker-pool mode is covered by the
		// workers exiting and needs no gate (a late message is merely queued with
		// nobody consuming, or counted as dropped).
		select {
		case <-s.done:
		default:
			go s.handler(msg)
		}
	default:
		select {
		case <-s.done:
		default:
			s.handler(msg)
		}
	}
}

// isDuplicate consults the DedupSet: by the caller's key when DedupKey is set
// (ok=false bypasses the set), otherwise by a hash of the payload, with empty
// payloads always delivered.
func (s *Subscriber) isDuplicate(msg *nats.Msg) bool {
	if s.dedupKey != nil {
		key, ok := s.dedupKey(msg)
		return ok && s.dedup.SeenKey(key)
	}
	if len(msg.Data) == 0 {
		return false
	}
	return s.dedup.Seen(msg.Data)
}

// worker consumes messages from the shared queue and calls the handler
// synchronously until Stop.
// The separate up-front done check matters: when several select cases are ready
// the choice is random, so after Stop a plain two-case select could keep
// consuming many backlogged messages before exiting; the up-front check bounds
// it to at most one more message after Stop.
func (s *Subscriber) worker() {
	defer s.workerWG.Done()
	for {
		select {
		case <-s.done:
			return
		default:
		}
		select {
		case <-s.done:
			return
		case msg := <-s.msgCh:
			s.handler(msg)
		}
	}
}
