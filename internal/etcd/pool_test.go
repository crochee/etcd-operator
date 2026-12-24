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

	"github.com/prometheus/client_golang/prometheus"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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

// fail makes the client answer the method with err.
func (c *poolClient) fail(method string, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.failures[method] = err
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

// startPool starts the pool the way a manager does, registering the metrics
// of the pools, and runs its sweep until stop is called, from the test or
// its cleanup; it fails the test when Start returns an error.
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

// pooled is how many clients the pool holds, leased and idle.
func pooled(t *testing.T, pool *ClientPool) int {
	t.Helper()
	pool.mu.Lock()
	defer pool.mu.Unlock()
	return len(pool.entries)
}

// poolMetricNames are the names under which the pool metrics are gathered.
var poolMetricNames = []string{poolHitsMetric, poolMissesMetric, poolEvictionsMetric, poolEntriesMetric}

// gatheredMetricNames returns the names of the metric families the
// controller-runtime registry gathers.
func gatheredMetricNames(t *testing.T) []string {
	t.Helper()
	families, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatalf("gathering the registry: %v", err)
	}
	names := make([]string, 0, len(families))
	for _, family := range families {
		names = append(names, family.GetName())
	}
	return names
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

// The metrics of the pools reach the controller-runtime registry when a
// pool starts: the second pool of a process finds them registered and
// starts as well.
func TestAClientPoolStartRegistersTheMetricsOnce(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for range 2 {
		if err := NewClientPool((&countingDialer{}).dial, 0, 0).Start(ctx); err != nil {
			t.Fatalf("starting a pool: %v", err)
		}
	}
	for _, name := range poolMetricNames {
		if !slices.Contains(gatheredMetricNames(t), name) {
			t.Errorf("the registry of controller-runtime should gather %s once a pool started", name)
		}
	}
}

// A host that registered a metric of the same name keeps the pools of the
// process from starting: Start answers the error the registration was
// refused with, the first pool's as every later one's, where the
// constructor used to panic.
func TestAClientPoolAnswersAHostMetricOfTheSameName(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	// The registry of a host holding a metric of the name of the pools. The
	// one registration of the process is aimed at it: what it refuses is
	// what every pool's Start answers.
	registry := prometheus.NewRegistry()
	registry.MustRegister(prometheus.NewCounter(prometheus.CounterOpts{Name: poolHitsMetric, Help: "the count of the host"}))
	var refused error
	register := registerPoolMetrics
	registerPoolMetrics = sync.OnceValue(func() error {
		refused = registerPoolMetricsOn(registry)
		return refused
	})
	t.Cleanup(func() { registerPoolMetrics = register })

	for range 2 {
		err := NewClientPool((&countingDialer{}).dial, 0, 0).Start(ctx)
		if refused == nil || !errors.Is(err, refused) {
			t.Errorf("starting a pool over a metric of the host should answer the refused registration %v, got %v", refused, err)
		}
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

// A lease whose call ran into its deadline is not pooled again: the member
// the client reaches may be gone without the connection having said so, and
// the next pass handed the client would stall on it the same way. Once the
// lease is released the pool holds nothing of it, the client is closed, and
// the next dial goes through the dialer.
func TestAClientThatLetACallRunOutOfTimeIsNotPooledAgain(t *testing.T) {
	inner := &countingDialer{}
	pool := NewClientPool(inner.dial, time.Hour, 0)
	endpoints, identity := poolEndpoints("c-0"), poolIdentity("cert")

	stalled := dialPool(t, pool, endpoints, identity)
	client := inner.client(0)
	client.fail("Alarms", context.DeadlineExceeded)
	if _, err := stalled.Alarms(context.Background()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("asking the alarms of a member that let the call run out of time: %v", err)
	}
	if held := pooled(t, pool); held != 1 {
		t.Fatalf("a lease in use keeps its client in the pool: %d clients", held)
	}

	releasePool(t, stalled)
	if closes := client.closeCount(); closes != 1 {
		t.Fatalf("the client a call stalled on should be closed once its lease is released, closed %d times", closes)
	}
	if held := pooled(t, pool); held != 0 {
		t.Fatalf("the pool should hold no client after a stalled lease, holds %d", held)
	}

	releasePool(t, dialPool(t, pool, endpoints, identity))
	if dials := inner.dials.Load(); dials != 2 {
		t.Fatalf("the dial after a stalled lease should dial again: %d dials in all, want two", dials)
	}
}

// The deadline of a call reaches the lease as the error of the context or as
// the status gRPC answers such a call with, wrapped by the client: either
// one stalls the lease. Any other error is the business of the pass: a
// learner not in sync, a user the cluster refuses, or a call the member
// refuses, leaves the client pooled.
func TestOnlyADeadlineStallsALease(t *testing.T) {
	ctx := context.Background()
	alarms := func(protocol Protocol) error {
		_, err := protocol.Alarms(ctx)
		return err
	}
	authEnabled := func(protocol Protocol) error {
		_, err := protocol.AuthEnabled(ctx)
		return err
	}
	promote := func(protocol Protocol) error { return protocol.Promote(ctx, 7) }
	rootUser := func(protocol Protocol) error { return protocol.EnsureRootUser(ctx, "root") }
	list := func(protocol Protocol) error {
		_, _, err := protocol.Members(ctx)
		return err
	}
	for _, tc := range []struct {
		name   string
		method string
		err    error
		call   func(Protocol) error
		stalls bool
	}{
		{name: "the deadline of the context", method: "Alarms", err: context.DeadlineExceeded, call: alarms, stalls: true},
		{name: "the status of gRPC", method: "AuthEnabled",
			err:  fmt.Errorf("asking for the status of authentication: %w", status.Error(codes.DeadlineExceeded, "context deadline exceeded")),
			call: authEnabled, stalls: true},
		{name: "a learner not in sync", method: "Promote", err: ErrLearnerNotReady, call: promote},
		{name: "a user the cluster refuses", method: "EnsureRootUser", err: rpctypes.ErrAuthFailed, call: rootUser},
		{name: "a call the member refuses", method: "Members", err: rpctypes.ErrRequestTooLarge, call: list},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inner := &countingDialer{}
			pool := NewClientPool(inner.dial, time.Hour, 0)
			endpoints, identity := poolEndpoints("c-0"), poolIdentity("cert")

			protocol := dialPool(t, pool, endpoints, identity)
			client := inner.client(0)
			client.fail(tc.method, tc.err)
			if err := tc.call(protocol); !errors.Is(err, tc.err) {
				t.Fatalf("the call should answer the error it was given, got %v", err)
			}
			releasePool(t, protocol)
			if closes := client.closeCount(); (closes == 1) != tc.stalls {
				t.Fatalf("stalls %t: the client should be closed exactly then, closed %d times", tc.stalls, closes)
			}
			if held := pooled(t, pool); (held == 0) != tc.stalls {
				t.Fatalf("stalls %t: the pool should hold no client exactly then, holds %d", tc.stalls, held)
			}

			releasePool(t, dialPool(t, pool, endpoints, identity))
			if dials := inner.dials.Load(); (dials == 2) != tc.stalls {
				t.Fatalf("stalls %t: exactly then the next dial dials again, %d dials in all", tc.stalls, dials)
			}
		})
	}
}

// A lease that stalled while another held the same client stalls the client
// for both: the client stays while a lease holds it, and goes, closed, when
// the last lease is released.
func TestAClientStalledUnderTwoLeasesGoesWithTheLastLease(t *testing.T) {
	inner := &countingDialer{}
	pool := NewClientPool(inner.dial, time.Hour, 0)
	endpoints, identity := poolEndpoints("c-0"), poolIdentity("cert")

	stalled := dialPool(t, pool, endpoints, identity)
	held := dialPool(t, pool, endpoints, identity)
	if inner.dials.Load() != 1 {
		t.Fatalf("two leases of one key dialed %d times, want once", inner.dials.Load())
	}
	client := inner.client(0)
	client.fail("Alarms", context.DeadlineExceeded)
	if _, err := stalled.Alarms(context.Background()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("asking the alarms: %v", err)
	}
	releasePool(t, stalled)
	if closes := client.closeCount(); closes != 0 {
		t.Fatalf("a client another lease still holds was closed %d times", closes)
	}
	if count := pooled(t, pool); count != 1 {
		t.Fatalf("a client another lease still holds should stay pooled: %d clients", count)
	}

	releasePool(t, held)
	if closes := client.closeCount(); closes != 1 {
		t.Fatalf("the client a lease stalled on should be closed with the last lease, closed %d times", closes)
	}
	if count := pooled(t, pool); count != 0 {
		t.Fatalf("the pool should hold no client once the last lease of a stalled one is released, holds %d", count)
	}
	releasePool(t, dialPool(t, pool, endpoints, identity))
	if dials := inner.dials.Load(); dials != 2 {
		t.Fatalf("the dial after the last lease should dial again: %d dials in all, want two", dials)
	}
}

// A member that lets the Status asked of it run into its deadline stalls the
// client dialed to it: the operator's own client reports the deadline, and
// the pool closes the client instead of idling it for the next pass, which
// dials it again. The client of the member that answered stays pooled. A
// member accepts the connection of the client of the cluster beside the one
// of its probe: clientv3 holds one per endpoint.
func TestAMemberThatStallsItsProbeIsDialedAgain(t *testing.T) {
	fake := startFakeEtcd(t)
	fake.members[1].answering = true
	fake.members[1].statusBlocks = true
	pool := NewClientPool(Dialer(zap.NewNop()), time.Hour, 0)
	stop := startPool(t, pool)
	ctx, cancel := context.WithTimeout(context.Background(), 4*memberStatusTimeout)
	defer cancel()
	listed := listThroughPool(t, ctx, pool, fake)
	before := readPoolMetrics(t)

	for pass := range 2 {
		probed, _ := probeMembers(ctx, pool.Dial, fake.identity(), listed)
		if !probed[0].Ready || probed[1].Ready {
			t.Fatalf("pass %d: alpha should answer and beta should not: %+v", pass+1, probed)
		}
		// Each member accepted the connection of the client of the cluster
		// too, which the pool keeps for both.
		if connections := fake.members[1].handshakes(); connections != int64(pass+2) {
			t.Errorf("pass %d: beta accepted %d connections, want %d: the client that stalled on it is dialed again", pass+1, connections, pass+2)
		}
		if connections := fake.members[0].handshakes(); connections != 2 {
			t.Errorf("pass %d: alpha accepted %d connections, want 2: those of the client of the cluster and of its own, both kept", pass+1, connections)
		}
	}
	if misses := readPoolMetrics(t).misses - before.misses; misses != 3 {
		t.Errorf("two passes made %d dials, want three: the client of alpha once, of beta once per pass", int64(misses))
	}
	if entries := readPoolMetrics(t).entries - before.entries; entries != 1 {
		t.Errorf("the pool should hold one client more than the client of the cluster: the one of alpha, and not the stalled one of beta, holds %d more",
			int64(entries))
	}
	stop()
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

// The metrics are in the registry as soon as the first pool exists, before
// any pool starts: a pool counts from its first dial, and a reader of the
// registry must not miss the dials of a pool that was never started. With
// the registration in Start, a test that read the registry between the
// construction and the Start of its own pool saw none of them.
func TestPoolMetricsAreRegisteredBeforeAPoolStarts(t *testing.T) {
	registry := prometheus.NewRegistry()
	register := registerPoolMetrics
	registerPoolMetrics = sync.OnceValue(func() error { return registerPoolMetricsOn(registry) })
	t.Cleanup(func() { registerPoolMetrics = register })

	// The counters are those of the whole process, so the test reads what
	// this pool adds to them.
	counts := func() map[string]float64 {
		t.Helper()
		families, err := registry.Gather()
		if err != nil {
			t.Fatalf("gathering the registry: %v", err)
		}
		sums := map[string]float64{}
		for _, family := range families {
			for _, sample := range family.GetMetric() {
				sums[family.GetName()] += sample.GetCounter().GetValue() + sample.GetGauge().GetValue()
			}
		}
		return sums
	}
	pool := NewClientPool((&countingDialer{}).dial, time.Hour, 0)
	before := counts()
	for _, name := range []string{poolHitsMetric, poolMissesMetric, poolEvictionsMetric, poolEntriesMetric} {
		if _, there := before[name]; !there {
			t.Errorf("%s should be in the registry as soon as a pool exists, before any pool starts", name)
		}
	}
	releasePool(t, dialPool(t, pool, poolEndpoints("c-0"), poolIdentity("cert")))
	after := counts()
	if misses, entries := after[poolMissesMetric]-before[poolMissesMetric], after[poolEntriesMetric]-before[poolEntriesMetric]; misses != 1 || entries != 1 {
		t.Errorf("a pool that never started should count its dial in the registry: 1 miss and 1 entry, got %v and %v", misses, entries)
	}
}

// The pool counts its hits, misses and evictions, and the clients it
// holds, in the controller-runtime registry.
func TestClientPoolMetrics(t *testing.T) {
	inner := &countingDialer{}
	pool := NewClientPool(inner.dial, 0, 1)
	startPool(t, pool)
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
	startPool(t, pool)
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
