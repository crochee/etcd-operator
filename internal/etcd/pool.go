package etcd

import (
	"container/list"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

// defaultPoolIdleTTL is how long a client of a protocol client pool stays
// open without a lease before the sweep closes it.
const defaultPoolIdleTTL = 90 * time.Second

// defaultPoolMaxSize is how many clients a protocol client pool holds open
// at once, leased or idle.
const defaultPoolMaxSize = 4096

// The metrics of every protocol client pool of the process: the pools of a
// process are counted together, without labels. Start registers them on the
// controller-runtime registry, once per process; what that one registration
// returned is what the Start of every pool of the process answers, so a
// metric of the same name registered by the host is an error the manager
// starts with, not a panic.
var (
	poolHits = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "etcd_operator_client_pool_hits_total",
		Help: "Dials served by the protocol client pools without dialing: a client was leased.",
	})
	poolMisses = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "etcd_operator_client_pool_misses_total",
		Help: "Dials the protocol client pools made through the dialer under them.",
	})
	poolEvictions = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "etcd_operator_client_pool_evictions_total",
		Help: "Clients the protocol client pools closed to make room for a new one.",
	})
	poolEntries = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "etcd_operator_client_pool_entries",
		Help: "Clients the protocol client pools hold open, leased and idle.",
	})
	registerPoolMetrics = sync.OnceValue(func() error { return registerPoolMetricsOn(metrics.Registry) })
)

// registerPoolMetricsOn registers the metrics of the pools on reg, and
// answers the first registration it refuses.
func registerPoolMetricsOn(reg prometheus.Registerer) error {
	for _, metric := range []prometheus.Collector{poolHits, poolMisses, poolEvictions, poolEntries} {
		if err := reg.Register(metric); err != nil {
			return err
		}
	}
	return nil
}

// ClientPool is a protocol client pool: a DialFunc over another one that
// keeps the client it dialed for the next dial of the same key, so the
// passes over a cluster stop opening a TLS connection each. The key is the
// endpoints in sorted order and the SHA-256 of the identity: a renewed
// certificate or a rotated CA dials again. The Protocol Dial returns
// leases the client; its Close releases the lease instead of closing the
// client, and callers close what they dialed exactly once. A call of a
// lease that ran into its deadline stalls it: the peer the client reaches
// may be gone without the connection having said so, so the client is
// closed with the lease instead of being handed to the next pass, which
// dials again. The sweep that Start runs closes a client idle for longer
// than the idle TTL, every client left is closed when Start returns, and a
// pool holding maxSize clients makes room for a new one by closing the
// least recently released. Dials of one key in flight together share a
// single inner dial. A pool is safe for concurrent use.
type ClientPool struct {
	dial    DialFunc
	idleTTL time.Duration
	maxSize int

	mu       sync.Mutex
	entries  map[poolKey]*poolEntry
	idle     *list.List
	inflight map[poolKey]*inflightDial
	// stopped is set when Start returned: nothing is pooled from then on.
	stopped bool
	// registerErr is what registering the metrics on the registry of the
	// process answered when the pool was built; Start returns it.
	registerErr error
}

// poolKey is what a client answers for: its endpoints in sorted order and
// the SHA-256 of its identity.
type poolKey struct {
	endpoints string
	identity  [sha256.Size]byte
}

// poolEntry is one client of a pool and the leases held on it.
type poolEntry struct {
	key      poolKey
	protocol Protocol
	// leases is how many dials hold the client.
	leases int
	// stalled is set once a lease on the client ran into the deadline of
	// one of its calls: the client goes with its last lease, closed, instead
	// of being idled for the next pass.
	stalled bool
	// held is false once the sweep, an eviction or the shutdown took the
	// client away and closed it.
	held bool
	// releasedAt is when the last lease was released, and idle its place
	// in the pool's idle list: nil while a lease is held.
	releasedAt time.Time
	idle       *list.Element
}

// inflightDial is an inner dial in progress: the dials of its key that come
// while it runs wait on done and share its outcome.
type inflightDial struct {
	done chan struct{}
	err  error
}

// NewClientPool returns a pool over dial that closes a client idle for
// idleTTL and holds at most maxSize clients. Zero takes the default: 90
// seconds, and 4096 clients.
func NewClientPool(dial DialFunc, idleTTL time.Duration, maxSize int) *ClientPool {
	if idleTTL <= 0 {
		idleTTL = defaultPoolIdleTTL
	}
	if maxSize <= 0 {
		maxSize = defaultPoolMaxSize
	}
	// The metrics are registered with the first pool of the process, not in
	// Start: a pool counts from its first dial, and a reader of the registry
	// must not miss the counts of a pool that is never started. A refused
	// registration is Start's to report: the pool itself works without it.
	return &ClientPool{
		dial:        dial,
		idleTTL:     idleTTL,
		maxSize:     maxSize,
		entries:     map[poolKey]*poolEntry{},
		idle:        &list.List{},
		inflight:    map[poolKey]*inflightDial{},
		registerErr: registerPoolMetrics(),
	}
}

// Dial leases the client the pool holds for the endpoints and the identity,
// or dials one through the dialer under the pool, which ctx bounds. A dial
// that finds an inner dial of its key in flight waits for it and shares its
// outcome. The Protocol returned leases the client: Close releases it.
func (p *ClientPool) Dial(ctx context.Context, endpoints []string, identity Identity) (Protocol, error) {
	key := poolKeyOf(endpoints, identity)
	var flight *inflightDial
	for flight == nil {
		p.mu.Lock()
		if entry := p.entries[key]; entry != nil {
			poolHits.Inc()
			p.leaseLocked(entry)
			p.mu.Unlock()
			return &leasedProtocol{Protocol: entry.protocol, pool: p, entry: entry}, nil
		}
		if waiting := p.inflight[key]; waiting != nil {
			p.mu.Unlock()
			<-waiting.done
			if waiting.err != nil {
				return nil, waiting.err
			}
			continue
		}
		flight = &inflightDial{done: make(chan struct{})}
		p.inflight[key] = flight
		poolMisses.Inc()
		p.mu.Unlock()
	}
	return p.dialInner(ctx, key, flight, endpoints, identity)
}

// dialInner makes the inner dial a flight stands for and settles the flight
// with its outcome: the client goes into the pool, leased, unless the pool
// is stopped or full with clients in use, in which case it is handed out on
// its own, closed by the Close of its caller.
func (p *ClientPool) dialInner(ctx context.Context, key poolKey, flight *inflightDial, endpoints []string, identity Identity) (Protocol, error) {
	protocol, err := p.dial(ctx, endpoints, identity)
	p.mu.Lock()
	var evicted Protocol
	if err == nil {
		protocol, evicted = p.admitLocked(key, protocol)
	}
	flight.err = err
	delete(p.inflight, key)
	close(flight.done)
	p.mu.Unlock()
	if evicted != nil {
		// Closing failure leaves nothing a retry fixes.
		_ = evicted.Close()
	}
	return protocol, err
}

// admitLocked puts a dialed client into the pool and returns it leased. A
// pool at maxSize first makes room by dropping its least recently released
// client, which is returned to be closed; a pool that is stopped or full
// with clients in use takes nothing, and the client is returned as it is.
func (p *ClientPool) admitLocked(key poolKey, protocol Protocol) (leased, evicted Protocol) {
	if p.stopped {
		return protocol, nil
	}
	if len(p.entries) >= p.maxSize {
		oldest := p.idle.Back()
		if oldest == nil {
			return protocol, nil
		}
		entry := oldest.Value.(*poolEntry)
		evicted = entry.protocol
		p.dropLocked(entry)
		poolEvictions.Inc()
	}
	entry := &poolEntry{key: key, protocol: protocol, leases: 1, held: true}
	p.entries[key] = entry
	poolEntries.Inc()
	return &leasedProtocol{Protocol: protocol, pool: p, entry: entry}, evicted
}

// leaseLocked adds a lease on entry and takes the client out of the idle
// list.
func (p *ClientPool) leaseLocked(entry *poolEntry) {
	entry.leases++
	if entry.idle != nil {
		p.idle.Remove(entry.idle)
		entry.idle = nil
	}
}

// release gives a lease on entry back, stalled when one of the calls of the
// lease ran into its deadline: the client is idle from now on once nobody
// holds it, unless any lease on it stalled, in which case it is closed
// instead, outside the lock: a peer that let a call run out of time may be
// gone, and the next dial goes through the dialer.
func (p *ClientPool) release(entry *poolEntry, stalled bool) {
	p.mu.Lock()
	entry.leases--
	entry.stalled = entry.stalled || stalled
	var client Protocol
	switch {
	case !entry.held:
		// The sweep, an eviction or the shutdown took the client already.
	case entry.leases > 0:
		// Another lease still holds the client: whether it goes is decided
		// when the last one is released.
	case entry.stalled:
		client = entry.protocol
		p.dropLocked(entry)
	default:
		entry.releasedAt = time.Now()
		entry.idle = p.idle.PushFront(entry)
	}
	p.mu.Unlock()
	if client != nil {
		// Closing failure leaves nothing a retry fixes.
		_ = client.Close()
	}
}

// dropLocked takes entry out of the pool, for its client to be closed.
func (p *ClientPool) dropLocked(entry *poolEntry) {
	entry.held = false
	delete(p.entries, entry.key)
	if entry.idle != nil {
		p.idle.Remove(entry.idle)
		entry.idle = nil
	}
	poolEntries.Dec()
}

// sweep closes the clients idle for longer than the TTL. The idle list is
// ordered by release, the oldest last, so the sweep stops at the first
// client still fresh.
func (p *ClientPool) sweep(now time.Time) {
	var expired []Protocol
	p.mu.Lock()
	for last := p.idle.Back(); last != nil; last = p.idle.Back() {
		entry := last.Value.(*poolEntry)
		if now.Sub(entry.releasedAt) <= p.idleTTL {
			break
		}
		expired = append(expired, entry.protocol)
		p.dropLocked(entry)
	}
	p.mu.Unlock()
	for _, client := range expired {
		// Closing failure leaves nothing a retry fixes.
		_ = client.Close()
	}
}

// closeAll closes every client the pool holds, the leased ones included.
func (p *ClientPool) closeAll() {
	p.mu.Lock()
	p.stopped = true
	clients := make([]Protocol, 0, len(p.entries))
	for _, entry := range p.entries {
		clients = append(clients, entry.protocol)
		p.dropLocked(entry)
	}
	p.mu.Unlock()
	for _, client := range clients {
		// Closing failure leaves nothing a retry fixes.
		_ = client.Close()
	}
}

// Start registers the metrics of the pools on the controller-runtime
// registry, unless a pool of the process did already, and returns the error
// of the registration when the host holds a metric of the same name. It
// runs the sweep of the pool, every third of the idle TTL, until ctx is
// done, and returns nil after closing every client left: the manager that
// ran it is stopping, and so are the passes that hold the leases.
func (p *ClientPool) Start(ctx context.Context) error {
	if p.registerErr != nil {
		return fmt.Errorf("registering the metrics of the protocol client pools: %w", p.registerErr)
	}
	ticker := time.NewTicker(p.idleTTL / 3)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			p.closeAll()
			return nil
		case <-ticker.C:
			p.sweep(time.Now())
		}
	}
}

// NeedLeaderElection keeps the pool on the elected replica: a standby holds
// no etcd clients.
func (p *ClientPool) NeedLeaderElection() bool {
	return true
}

// leasedProtocol is the Protocol a pool hands out: its calls reach the
// pooled client, and Close releases the lease instead of closing it. Every
// call answers through settled: one that ran into its deadline marks the
// lease stalled, and the client of a stalled lease is closed with it.
type leasedProtocol struct {
	Protocol
	pool  *ClientPool
	entry *poolEntry
	// stalled is set by a call of the lease that ran into its deadline. A
	// lease serves one caller at a time, and is closed after its calls.
	stalled bool
	release sync.Once
}

// Members lists the members of the cluster and its ID; see Protocol.
func (l *leasedProtocol) Members(ctx context.Context) ([]Member, uint64, error) {
	members, clusterID, err := l.Protocol.Members(ctx)
	return members, clusterID, l.settled(err)
}

// Status returns the member the protocol was dialed with; see Protocol.
func (l *leasedProtocol) Status(ctx context.Context) (Member, error) {
	member, err := l.Protocol.Status(ctx)
	return member, l.settled(err)
}

// AddLearner adds a member as a learner; see Protocol.
func (l *leasedProtocol) AddLearner(ctx context.Context, peerURL string) (uint64, error) {
	id, err := l.Protocol.AddLearner(ctx, peerURL)
	return id, l.settled(err)
}

// Promote turns the learner into a voter; see Protocol.
func (l *leasedProtocol) Promote(ctx context.Context, memberID uint64) error {
	return l.settled(l.Protocol.Promote(ctx, memberID))
}

// Remove takes the member out of the configuration; see Protocol.
func (l *leasedProtocol) Remove(ctx context.Context, memberID uint64) error {
	return l.settled(l.Protocol.Remove(ctx, memberID))
}

// AuthEnabled reports whether the cluster authenticates its clients; see
// Protocol.
func (l *leasedProtocol) AuthEnabled(ctx context.Context) (bool, error) {
	enabled, err := l.Protocol.AuthEnabled(ctx)
	return enabled, l.settled(err)
}

// EnsureRootUser makes sure the user exists with the root role; see
// Protocol.
func (l *leasedProtocol) EnsureRootUser(ctx context.Context, name string) error {
	return l.settled(l.Protocol.EnsureRootUser(ctx, name))
}

// EnableAuth turns authentication on; see Protocol.
func (l *leasedProtocol) EnableAuth(ctx context.Context) error {
	return l.settled(l.Protocol.EnableAuth(ctx))
}

// Alarms lists the active alarms; see Protocol.
func (l *leasedProtocol) Alarms(ctx context.Context) ([]Alarm, error) {
	alarms, err := l.Protocol.Alarms(ctx)
	return alarms, l.settled(err)
}

// Revision returns the current keyspace revision; see Protocol.
func (l *leasedProtocol) Revision(ctx context.Context) (int64, error) {
	revision, err := l.Protocol.Revision(ctx)
	return revision, l.settled(err)
}

// Compact compacts the keyspace through rev; see Protocol.
func (l *leasedProtocol) Compact(ctx context.Context, rev int64) error {
	return l.settled(l.Protocol.Compact(ctx, rev))
}

// Defragment reclaims the wasted space of the backend; see Protocol.
func (l *leasedProtocol) Defragment(ctx context.Context) error {
	return l.settled(l.Protocol.Defragment(ctx))
}

// Disarm deactivates the named alarm type; see Protocol.
func (l *leasedProtocol) Disarm(ctx context.Context, alarm string) error {
	return l.settled(l.Protocol.Disarm(ctx, alarm))
}

// MoveLeader asks the connected member to transfer leadership; see Protocol.
func (l *leasedProtocol) MoveLeader(ctx context.Context, transferee uint64) error {
	return l.settled(l.Protocol.MoveLeader(ctx, transferee))
}

// Close releases the lease; closing the same lease again does nothing.
func (l *leasedProtocol) Close() error {
	l.release.Do(func() { l.pool.release(l.entry, l.stalled) })
	return nil
}

// settled is how a call of the lease answers: the error as the call gave
// it, and a lease marked stalled when the call ran into its deadline.
func (l *leasedProtocol) settled(err error) error {
	if isDeadline(err) {
		l.stalled = true
	}
	return err
}

// isDeadline reports whether err is a call that ran out of time: the error
// of a context whose deadline passed, or the status gRPC answers such a
// call with. The connection to a peer that let a call run into its deadline
// may well still look open; that it does says nothing of the peer.
func isDeadline(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded
}

var _ Protocol = (*leasedProtocol)(nil)

// poolKeyOf returns the key of a client: its endpoints in sorted order and
// the SHA-256 of its identity, so the pool keeps no identity bytes and a
// renewed certificate or a rotated CA is another client.
func poolKeyOf(endpoints []string, identity Identity) poolKey {
	digest := sha256.New()
	digest.Write(identity.CA)
	digest.Write(identity.Certificate)
	digest.Write(identity.Key)
	var sum [sha256.Size]byte
	digest.Sum(sum[:0])
	return poolKey{
		endpoints: strings.Join(slices.Sorted(slices.Values(endpoints)), "\n"),
		identity:  sum,
	}
}
