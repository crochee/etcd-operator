package etcd

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/zap"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

// The protocol client pool metrics in the controller-runtime registry.
const (
	poolHitsMetric      = "etcd_operator_client_pool_hits_total"
	poolMissesMetric    = "etcd_operator_client_pool_misses_total"
	poolEvictionsMetric = "etcd_operator_client_pool_evictions_total"
	poolEntriesMetric   = "etcd_operator_client_pool_entries"
)

// poolClient is the client the counting dialer hands out: a fakeProtocol
// whose Close is counted, so a test can tell which client was closed, and
// how often.
type poolClient struct {
	*fakeProtocol
	closed atomic.Int64
}

// Close counts the closing instead of recording it.
func (c *poolClient) Close() error {
	c.closed.Add(1)
	return nil
}

// closeCount is how often the client was closed.
func (c *poolClient) closeCount() int64 {
	return c.closed.Load()
}

// countingDialer is the DialFunc the pools wrap in the tests: it counts
// its dials, keeps the clients it handed out, and holds every inner dial
// back until the test closes its gate, when there is one.
type countingDialer struct {
	// gate holds the inner dials back until it is closed.
	gate chan struct{}
	// err is what a dial returns instead of a client.
	err error

	dials atomic.Int64

	mu     sync.Mutex
	handed []*poolClient
}

// dial hands out a new client, behind the gate when there is one.
func (d *countingDialer) dial(ctx context.Context, _ []string, _ Identity) (Protocol, error) {
	d.dials.Add(1)
	if d.gate != nil {
		select {
		case <-d.gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if d.err != nil {
		return nil, d.err
	}
	client := &poolClient{fakeProtocol: newFakeProtocol()}
	d.mu.Lock()
	d.handed = append(d.handed, client)
	d.mu.Unlock()
	return client, nil
}

// client returns the n-th client the dialer handed out.
func (d *countingDialer) client(n int) *poolClient {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.handed[n]
}

// poolEndpoints returns the client URLs of the members, the way a pass
// dials a cluster.
func poolEndpoints(members ...string) []string {
	urls := make([]string, 0, len(members))
	for _, member := range members {
		urls = append(urls, fmt.Sprintf("https://%s.cluster.ns.svc:2379", member))
	}
	return urls
}

// poolIdentity is the admin credential carrying the certificate named: a
// renewed certificate is another identity.
func poolIdentity(certificate string) Identity {
	return Identity{CA: []byte("ca"), Certificate: []byte(certificate), Key: []byte("key")}
}

// dialPool dials the pool for the endpoints and the identity, and fails the
// test on an error.
func dialPool(t *testing.T, pool *ClientPool, endpoints []string, identity Identity) Protocol {
	t.Helper()
	protocol, err := pool.Dial(context.Background(), endpoints, identity)
	if err != nil {
		t.Fatalf("dialing %v: %v", endpoints, err)
	}
	return protocol
}

// releasePool gives the lease of the protocol back.
func releasePool(t *testing.T, protocol Protocol) {
	t.Helper()
	if err := protocol.Close(); err != nil {
		t.Fatalf("releasing the client: %v", err)
	}
}

// startPool runs the sweep of the pool until stop is called, from the test
// or its cleanup, and fails the test when Start returns an error.
func startPool(t *testing.T, pool *ClientPool) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- pool.Start(ctx) }()
	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			if err := <-done; err != nil {
				t.Errorf("Start returned %v", err)
			}
		})
	}
	t.Cleanup(stop)
	return stop
}

// poolEventually fails the test unless cond holds within a few seconds.
func poolEventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	const timeout = 10 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	err := wait.PollUntilContextTimeout(ctx, 5*time.Millisecond, timeout, true, func(context.Context) (bool, error) {
		return cond(), nil
	})
	if err != nil {
		t.Fatalf("waiting for %s: %v", what, err)
	}
}

// poolMetricValues is what the four pool metrics read.
type poolMetricValues struct {
	hits, misses, evictions, entries float64
}

// readPoolMetrics reads the pool metrics from the controller-runtime
// registry: a metric no pool registered yet reads 0.
func readPoolMetrics(t *testing.T) poolMetricValues {
	t.Helper()
	families, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatalf("gathering the registry: %v", err)
	}
	var values poolMetricValues
	for _, family := range families {
		var sum float64
		for _, sample := range family.GetMetric() {
			sum += sample.GetCounter().GetValue() + sample.GetGauge().GetValue()
		}
		switch family.GetName() {
		case poolHitsMetric:
			values.hits = sum
		case poolMissesMetric:
			values.misses = sum
		case poolEvictionsMetric:
			values.evictions = sum
		case poolEntriesMetric:
			values.entries = sum
		}
	}
	return values
}

// dialOutcome is what one of the concurrent dials returned.
type dialOutcome struct {
	protocol Protocol
	err      error
}

// dialConcurrently dials the pool from n goroutines at once, calls entered
// once they are all under way, and returns what they returned.
func dialConcurrently(t *testing.T, pool *ClientPool, endpoints []string, identity Identity, n int, entered func()) []dialOutcome {
	t.Helper()
	var underWay, returned sync.WaitGroup
	underWay.Add(n)
	returned.Add(n)
	outcomes := make(chan dialOutcome, n)
	for range n {
		go func() {
			defer returned.Done()
			underWay.Done()
			protocol, err := pool.Dial(context.Background(), endpoints, identity)
			outcomes <- dialOutcome{protocol: protocol, err: err}
		}()
	}
	underWay.Wait()
	entered()
	done := make(chan struct{})
	go func() {
		returned.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the concurrent dials did not return")
	}
	close(outcomes)
	var results []dialOutcome
	for outcome := range outcomes {
		results = append(results, outcome)
	}
	return results
}

// A dial of the same endpoints and identity takes the client the dial
// before released: one inner dial, nothing closed, whichever order the
// endpoints come in.
func TestClientPoolReusesTheClientOfAKey(t *testing.T) {
	inner := &countingDialer{}
	pool := NewClientPool(inner.dial, 0, 0)
	endpoints := poolEndpoints("c-0", "c-1", "c-2")

	releasePool(t, dialPool(t, pool, endpoints, poolIdentity("cert")))
	if inner.dials.Load() != 1 {
		t.Fatalf("the first dial dialed %d times, want once", inner.dials.Load())
	}

	slices.Reverse(endpoints)
	releasePool(t, dialPool(t, pool, endpoints, poolIdentity("cert")))
	if inner.dials.Load() != 1 {
		t.Fatalf("a dial of the same key dialed again: %d dials", inner.dials.Load())
	}
	if closes := inner.client(0).closeCount(); closes != 0 {
		t.Fatalf("releasing the client closed it %d times", closes)
	}
}

// A renewed certificate is another identity: the pool dials again, and each
// client answers for its own identity. The client of the old identity is
// closed once it has been idle for the TTL, while the renewed one, in use,
// is left alone.
func TestClientPoolDialsAgainForAnotherIdentity(t *testing.T) {
	inner := &countingDialer{}
	pool := NewClientPool(inner.dial, 300*time.Millisecond, 0)
	stop := startPool(t, pool)
	endpoints := poolEndpoints("c-0")

	releasePool(t, dialPool(t, pool, endpoints, poolIdentity("before-renewal")))
	releasePool(t, dialPool(t, pool, endpoints, poolIdentity("after-renewal")))
	if inner.dials.Load() != 2 {
		t.Fatalf("a renewed certificate made %d dials in all, want twice", inner.dials.Load())
	}
	// Both identities keep their client: neither dials again.
	releasePool(t, dialPool(t, pool, endpoints, poolIdentity("before-renewal")))
	renewed := dialPool(t, pool, endpoints, poolIdentity("after-renewal"))
	if inner.dials.Load() != 2 {
		t.Fatalf("two identities made %d dials in all, want twice", inner.dials.Load())
	}

	poolEventually(t, "the client of the old identity to be swept", func() bool {
		return inner.client(0).closeCount() == 1
	})
	if inner.client(1).closeCount() != 0 {
		t.Fatal("the client of the renewed identity was closed while in use")
	}

	releasePool(t, renewed)
	stop()
	if inner.client(1).closeCount() != 1 {
		t.Fatal("the client left idle should be closed when Start returns")
	}
}

// The sweep closes a client idle for longer than the TTL and keeps the ones
// in use or just released; closing whatever is left is what Start does once
// its context is done.
func TestClientPoolSweepClosesIdleClients(t *testing.T) {
	inner := &countingDialer{}
	pool := NewClientPool(inner.dial, 300*time.Millisecond, 0)
	stop := startPool(t, pool)
	identity := poolIdentity("cert")

	releasePool(t, dialPool(t, pool, poolEndpoints("c-0"), identity))
	inUse := dialPool(t, pool, poolEndpoints("c-1"), identity)
	poolEventually(t, "the idle client to be swept", func() bool {
		return inner.client(0).closeCount() == 1
	})

	releasePool(t, dialPool(t, pool, poolEndpoints("c-2"), identity))
	if inner.client(2).closeCount() != 0 {
		t.Fatal("a client just released was swept")
	}
	if inner.client(1).closeCount() != 0 {
		t.Fatal("a client in use was swept")
	}

	stop()
	if inUseCloses, idleCloses := inner.client(1).closeCount(), inner.client(2).closeCount(); inUseCloses != 1 || idleCloses != 1 {
		t.Fatalf("clients left open when Start returned: the one in use %d times, the idle one %d times", inUseCloses, idleCloses)
	}
	// The lease that outlived Start is released without a second closing.
	releasePool(t, inUse)
	if inner.client(1).closeCount() != 1 {
		t.Fatalf("a lease released after Start returned closed the client %d times", inner.client(1).closeCount())
	}
}

// Start returns nil as soon as its context is done, on a pool holding
// nothing too.
func TestClientPoolStartReturnsWhenStopped(t *testing.T) {
	pool := NewClientPool((&countingDialer{}).dial, 0, 0)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := pool.Start(ctx); err != nil {
		t.Fatalf("Start returned %v, want nil", err)
	}
}

// At the cap, a new client takes the place of the least recently released
// one, which is closed; a client in use is never evicted, so a new client
// with no place to go is handed out on its own and closed by its caller.
func TestClientPoolEvictsTheLeastRecentlyReleasedAtTheCap(t *testing.T) {
	inner := &countingDialer{}
	pool := NewClientPool(inner.dial, time.Hour, 2)
	identity := poolIdentity("cert")

	releasePool(t, dialPool(t, pool, poolEndpoints("c-0"), identity))
	releasePool(t, dialPool(t, pool, poolEndpoints("c-1"), identity))
	// Taking c-0 again makes c-1 the least recently released.
	releasePool(t, dialPool(t, pool, poolEndpoints("c-0"), identity))
	if inner.dials.Load() != 2 {
		t.Fatalf("a dial of a pooled key dialed again: %d dials", inner.dials.Load())
	}

	releasePool(t, dialPool(t, pool, poolEndpoints("c-2"), identity))
	if evicted, kept := inner.client(1).closeCount(), inner.client(0).closeCount(); evicted != 1 || kept != 0 {
		t.Fatalf("c-1 should be the client evicted: c-1 closed %d times, c-0 %d times", evicted, kept)
	}

	// c-2 was released after c-0: c-0 is the least recently released now.
	releasePool(t, dialPool(t, pool, poolEndpoints("c-1"), identity))
	if evicted, kept := inner.client(0).closeCount(), inner.client(2).closeCount(); evicted != 1 || kept != 0 {
		t.Fatalf("c-0 should be the client evicted: c-0 closed %d times, c-2 %d times", evicted, kept)
	}
	if inner.dials.Load() != 4 {
		t.Fatalf("two new keys made %d dials in all, want four", inner.dials.Load())
	}

	// Both places are taken by clients in use.
	inUse := []Protocol{
		dialPool(t, pool, poolEndpoints("c-2"), identity),
		dialPool(t, pool, poolEndpoints("c-1"), identity),
	}
	releasePool(t, dialPool(t, pool, poolEndpoints("c-3"), identity))
	if inner.dials.Load() != 5 {
		t.Fatalf("a key without a place made %d dials in all, want five", inner.dials.Load())
	}
	if inner.client(4).closeCount() != 1 {
		t.Fatal("a client the pool had no room for should be closed by the caller's Close")
	}
	for _, protocol := range inUse {
		releasePool(t, protocol)
	}
	if c2Closes, c1Closes := inner.client(2).closeCount(), inner.client(3).closeCount(); c2Closes != 0 || c1Closes != 0 {
		t.Fatalf("clients in use were evicted: c-2 closed %d times, c-1 %d times", c2Closes, c1Closes)
	}
}

// Dials of one key in flight together share a single inner dial and the
// client it produced: each gets a lease, and the client is idle only once
// the last lease is released.
func TestClientPoolDialsAKeyOnceConcurrently(t *testing.T) {
	inner := &countingDialer{gate: make(chan struct{})}
	pool := NewClientPool(inner.dial, time.Hour, 1)
	identity := poolIdentity("cert")
	endpoints := poolEndpoints("c-0")
	const concurrent = 8

	// The inner dial is held back until every dial is under way, so the
	// seven behind the first find its dial in progress and wait for it.
	outcomes := dialConcurrently(t, pool, endpoints, identity, concurrent, func() {
		poolEventually(t, "the inner dial to be in flight", func() bool { return inner.dials.Load() == 1 })
		close(inner.gate)
	})
	var held []Protocol
	for _, outcome := range outcomes {
		if outcome.err != nil {
			t.Fatalf("dialing: %v", outcome.err)
		}
		held = append(held, outcome.protocol)
	}
	if inner.dials.Load() != 1 {
		t.Fatalf("the %d concurrent dials dialed %d times, want once", concurrent, inner.dials.Load())
	}

	// The one place stays taken while any of the eight holds the client.
	for _, protocol := range held[:concurrent-1] {
		releasePool(t, protocol)
	}
	releasePool(t, dialPool(t, pool, poolEndpoints("c-1"), identity))
	if inner.client(1).closeCount() != 1 {
		t.Fatal("a client the pool had no room for should be closed by the caller's Close")
	}
	releasePool(t, held[concurrent-1])
	releasePool(t, dialPool(t, pool, poolEndpoints("c-2"), identity))
	if inner.client(0).closeCount() != 1 {
		t.Fatal("the client released last should be evicted once it is idle")
	}
}

// Dials of one key in flight together share a failed inner dial as they
// share a good one: one dial, and every one of them gets its error. The
// failed key is not left in flight: a later dial dials again.
func TestClientPoolConcurrentDialsShareAFailedDial(t *testing.T) {
	errUnreachable := errors.New("etcd is unreachable")
	inner := &countingDialer{gate: make(chan struct{}), err: errUnreachable}
	pool := NewClientPool(inner.dial, 0, 0)
	endpoints, identity := poolEndpoints("c-0"), poolIdentity("cert")

	outcomes := dialConcurrently(t, pool, endpoints, identity, 3, func() {
		poolEventually(t, "the inner dial to be in flight", func() bool { return inner.dials.Load() == 1 })
		close(inner.gate)
	})
	if inner.dials.Load() != 1 {
		t.Fatalf("the %d concurrent dials dialed %d times, want once", len(outcomes), inner.dials.Load())
	}
	for _, outcome := range outcomes {
		if !errors.Is(outcome.err, errUnreachable) {
			t.Fatalf("a dial sharing the one in flight returned %v, want its error", outcome.err)
		}
	}

	inner.err = nil
	releasePool(t, dialPool(t, pool, endpoints, identity))
	if inner.dials.Load() != 2 {
		t.Fatalf("a dial after the failure made %d dials in all, want twice", inner.dials.Load())
	}
}

// A pool Start left behind pools nothing: a dial goes through to the dialer
// under the pool, and the caller's Close closes the client.
func TestClientPoolPoolsNothingOnceStopped(t *testing.T) {
	inner := &countingDialer{}
	pool := NewClientPool(inner.dial, 0, 0)
	stop := startPool(t, pool)
	stop()

	for range 2 {
		releasePool(t, dialPool(t, pool, poolEndpoints("c-0"), poolIdentity("cert")))
	}
	if inner.dials.Load() != 2 {
		t.Fatalf("two dials of one key made %d dials, want two", inner.dials.Load())
	}
	if first, second := inner.client(0).closeCount(), inner.client(1).closeCount(); first != 1 || second != 1 {
		t.Fatalf("the callers' Close should close the clients: %d and %d times", first, second)
	}
}

// The calls on a leased protocol reach the client under it, and releasing
// it leaves the client open.
func TestClientPoolLeasedProtocolReachesTheClient(t *testing.T) {
	inner := &countingDialer{}
	pool := NewClientPool(inner.dial, 0, 0)
	ctx := context.Background()

	protocol := dialPool(t, pool, poolEndpoints("c-0"), poolIdentity("cert"))
	client := inner.client(0)
	client.members = []Member{{Name: "c-0", ID: 1, Ready: true, Leader: true}}
	client.revision = 42

	members, _, err := protocol.Members(ctx)
	if err != nil || !slices.Equal(members, client.members) {
		t.Fatalf("the members reached: %v, %v", members, err)
	}
	if err := protocol.EnableAuth(ctx); err != nil {
		t.Fatalf("enabling auth: %v", err)
	}
	if enabled, err := protocol.AuthEnabled(ctx); err != nil || !enabled {
		t.Fatalf("auth enabled reached: %t, %v", enabled, err)
	}
	if revision, err := protocol.Revision(ctx); err != nil || revision != 42 {
		t.Fatalf("the revision reached: %d, %v", revision, err)
	}

	releasePool(t, protocol)
	if client.closeCount() != 0 {
		t.Fatalf("releasing the protocol closed the client %d times", client.closeCount())
	}
}

// The operator's own dialer goes through the pool the way the operator runs
// it: the client the first pass dialed answers the second, and once the
// sweep closed it the next pass dials again.
func TestClientPoolPoolsTheOperatorsDialer(t *testing.T) {
	fake := startFakeEtcd(t)
	fake.members[1].answering = true
	pool := NewClientPool(Dialer(zap.NewNop()), 300*time.Millisecond, 0)
	stop := startPool(t, pool)
	ctx := protocolContext(t)
	before := readPoolMetrics(t)

	for range 2 {
		listed := listThroughPool(t, ctx, pool, fake)
		if len(listed) != 2 {
			t.Fatalf("listing the members through the pooled client: %d members", len(listed))
		}
		// Every member is probed over the client the pool keeps for its
		// client URL.
		probed, _ := probeMembers(ctx, pool.Dial, fake.identity(), listed)
		if !probed[0].Ready || !probed[1].Ready {
			t.Fatalf("probing the members through the pooled clients: %+v", probed)
		}
	}
	if misses := readPoolMetrics(t).misses - before.misses; misses != 3 {
		t.Fatalf("two passes made %d dials, want three: the client of the cluster and one per member", int64(misses))
	}

	poolEventually(t, "the idle clients to be swept", func() bool {
		return readPoolMetrics(t).entries == before.entries
	})
	releasePool(t, dialPool(t, pool, fake.endpoints, fake.identity()))
	if misses := readPoolMetrics(t).misses - before.misses; misses != 4 {
		t.Fatalf("the dial after the sweep made %d dials in all, want four", int64(misses))
	}
	stop()
}

// The pool counts its hits, misses and evictions, and the clients it
// holds, in the controller-runtime registry.
func TestClientPoolMetrics(t *testing.T) {
	inner := &countingDialer{}
	pool := NewClientPool(inner.dial, 0, 1)
	identity := poolIdentity("cert")

	before := readPoolMetrics(t)
	assertDelta := func(when string, want poolMetricValues) {
		t.Helper()
		got := readPoolMetrics(t)
		got.hits -= before.hits
		got.misses -= before.misses
		got.evictions -= before.evictions
		got.entries -= before.entries
		if got != want {
			t.Fatalf("the pool metrics %s: got %+v, want %+v", when, got, want)
		}
	}

	releasePool(t, dialPool(t, pool, poolEndpoints("c-0"), identity))
	assertDelta("after a miss", poolMetricValues{misses: 1, entries: 1})

	releasePool(t, dialPool(t, pool, poolEndpoints("c-0"), identity))
	assertDelta("after a hit", poolMetricValues{hits: 1, misses: 1, entries: 1})

	// The pool of one client evicts the client of c-0 for the client of c-1.
	releasePool(t, dialPool(t, pool, poolEndpoints("c-1"), identity))
	assertDelta("after an eviction", poolMetricValues{hits: 1, misses: 2, evictions: 1, entries: 1})
}

// Zero settings take the defaults: a client stays idle for 90 seconds before
// the sweep closes it, and the pool holds 4096 clients before it evicts the
// least recently released one for the next.
func TestNewClientPoolTakesTheDefaultsForZeros(t *testing.T) {
	inner := &countingDialer{}
	pool := NewClientPool(inner.dial, 0, 0)
	identity := poolIdentity("cert")

	// A sweep just before the default TTL keeps the idle client; one just
	// after it closes the client.
	releasePool(t, dialPool(t, pool, poolEndpoints("c-ttl"), identity))
	pool.sweep(time.Now().Add(defaultPoolIdleTTL - time.Second))
	if inner.client(0).closeCount() != 0 {
		t.Fatal("a client idle for less than the default TTL was swept")
	}
	pool.sweep(time.Now().Add(defaultPoolIdleTTL + time.Second))
	if inner.client(0).closeCount() != 1 {
		t.Fatal("a client idle for longer than the default TTL should be swept")
	}

	before := readPoolMetrics(t).evictions
	for i := range defaultPoolMaxSize {
		releasePool(t, dialPool(t, pool, poolEndpoints(fmt.Sprintf("c-%d", i)), identity))
	}
	if evictions := readPoolMetrics(t).evictions - before; evictions != 0 {
		t.Fatalf("%d clients evicted below the default cap, want none", int64(evictions))
	}

	releasePool(t, dialPool(t, pool, poolEndpoints("c-extra"), identity))
	if evictions := readPoolMetrics(t).evictions - before; evictions != 1 {
		t.Fatalf("%d clients evicted at the default cap, want one", int64(evictions))
	}
	// The clients of c-0 on follow the one of c-ttl.
	if inner.client(1).closeCount() != 1 {
		t.Fatal("the least recently released client should be the one evicted")
	}
}
