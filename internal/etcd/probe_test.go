package etcd

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// probeBarrierWait is how long a probe waits for the other probes of the
// cluster: asked one after the other, each times out alone.
const probeBarrierWait = 2 * memberStatusTimeout

var errNoOtherProbe = errors.New("the other probes of the members are not in flight")

// probeBarrier holds the Status of every member's probe until want of them
// are in flight at once, then lets them all through, and remembers whether
// that ever happened. A probe that is not released gives up when its context
// ends or after probeBarrierWait.
type probeBarrier struct {
	want    int
	release chan struct{}
	mu      sync.Mutex
	probes  int
	waiting int
	filled  bool
}

func newProbeBarrier(want int) *probeBarrier {
	return &probeBarrier{want: want, release: make(chan struct{})}
}

// status holds the Status of the protocol's probe until the barrier is
// filled, then lets the protocol answer.
func (b *probeBarrier) status(ctx context.Context, protocol Protocol) (Member, error) {
	b.mu.Lock()
	b.probes++
	b.waiting++
	if b.waiting == b.want {
		b.filled = true
		close(b.release)
	}
	b.mu.Unlock()
	defer func() {
		b.mu.Lock()
		b.waiting--
		b.mu.Unlock()
	}()
	timer := time.NewTimer(probeBarrierWait)
	defer timer.Stop()
	select {
	case <-b.release:
		return protocol.Status(ctx)
	case <-ctx.Done():
		return Member{}, ctx.Err()
	case <-timer.C:
		return Member{}, errNoOtherProbe
	}
}

// state returns whether the barrier was ever filled and how many probes
// asked.
func (b *probeBarrier) state() (filled bool, probes int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.filled, b.probes
}

// memberProbeDial wraps dial so that the probe of one member — a dial on the
// client URL of that member alone — gets a protocol of the test's making,
// built on the one the dial returned and that client URL. Every other dial,
// the cluster-wide one first, goes to dial untouched.
func memberProbeDial(dial DialFunc, probe func(Protocol, string) Protocol) DialFunc {
	return func(ctx context.Context, endpoints []string, identity Identity) (Protocol, error) {
		protocol, err := dial(ctx, endpoints, identity)
		if err != nil || len(endpoints) != 1 {
			return protocol, err
		}
		return probe(protocol, endpoints[0]), nil
	}
}

// hookedProtocol is the protocol of one member's probe with calls of the
// test's making in place of its own: a nil hook leaves the call to the
// protocol the dial returned.
type hookedProtocol struct {
	Protocol
	status func(context.Context, Protocol) (Member, error)
	alarms func(context.Context, Protocol) ([]Alarm, error)
}

func (p *hookedProtocol) Status(ctx context.Context) (Member, error) {
	if p.status == nil {
		return p.Protocol.Status(ctx)
	}
	return p.status(ctx, p.Protocol)
}

func (p *hookedProtocol) Alarms(ctx context.Context) ([]Alarm, error) {
	if p.alarms == nil {
		return p.Protocol.Alarms(ctx)
	}
	return p.alarms(ctx, p.Protocol)
}

// neverAnswers waits for the context to end, noting in budget what was left
// of it, and answers the context's error.
func neverAnswers(ctx context.Context, budget *time.Duration) error {
	if deadline, ok := ctx.Deadline(); ok {
		*budget = time.Until(deadline)
	}
	<-ctx.Done()
	return ctx.Err()
}

// The probes of the members run at once, each over a connection dialed to its
// member and released after: every Status waits until the three probes of the
// cluster are in flight, and a pass that asked the members one after the
// other never fills the barrier. Each member is dialed once and asked its
// status and its alarms once, beside the dial of the cluster, whose own
// connection is asked for neither.
func TestProbesOfTheMembersRunAtOnceOverAConnectionEach(t *testing.T) {
	h := newHarness(t)
	cluster, members := h.readyCluster("east", 3)
	barrier := newProbeBarrier(len(members))
	h.reconciler.Dial = memberProbeDial(h.protocol.dial, func(protocol Protocol, _ string) Protocol {
		return &hookedProtocol{Protocol: protocol, status: barrier.status}
	})
	// The settling passes are not counted: the pass below is.
	h.resetProtocolCalls()
	dials := h.dialMark()

	h.reconcile(cluster)

	filled, probes := barrier.state()
	if !filled {
		t.Fatalf("the %d probes of the members were never in flight at once (%d asked)", len(members), probes)
	}
	if probes != len(members) {
		t.Errorf("every member should be probed once, want %d probes got %d", len(members), probes)
	}
	var want []string
	for _, member := range members {
		want = append(want, ClientURL(cluster, member.Name))
	}
	slices.Sort(want)
	if got := h.probedDialsSince(dials); !slices.Equal(got, want) {
		t.Errorf("each member should be probed over a connection dialed to its client URL alone, dialed %v, want %v", got, want)
	}
	if status, alarms := h.callCount("Status"), h.callCount("Alarms"); status != len(members) || alarms != len(members) {
		t.Errorf("each member should be asked its status and its alarms once, want %d Status and %d Alarms calls, got %d and %d",
			len(members), len(members), status, alarms)
	}
	if opened, released := h.dialMark()-dials, h.callCount("Close"); opened != len(members)+1 || released != opened {
		t.Errorf("a pass should dial the cluster once and every member once, and release each: opened %d, released %d", opened, released)
	}
}

// A probe whose Status or whose alarms never answer costs the pass the
// timeout of that call and no more: the pass ends once it is over, and the
// status and the alarms it carries are those of the members that answered. A
// member that does not answer its Status is not Ready and is not asked its
// alarms; one whose alarms do not answer is Ready and contributes none.
func TestAProbeThatNeverAnswersEndsAtItsTimeout(t *testing.T) {
	for _, tc := range []struct {
		name       string
		call       string
		timeout    time.Duration
		alarms     int
		mutedReady bool
	}{
		{name: "Status", call: "Status", timeout: memberStatusTimeout, alarms: 2},
		{name: "Alarms", call: "Alarms", timeout: memberAlarmTimeout, alarms: 3, mutedReady: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			cluster, members := h.readyCluster("east", 3)
			muted := ClientURL(cluster, memberByName(t, members, "east-0").Name)
			alarmsOf := map[string][]Alarm{}
			for _, member := range members {
				alarmsOf[ClientURL(cluster, member.Name)] = []Alarm{{Type: "NOSPACE", MemberID: h.memberIDOf(cluster, member.Name)}}
			}
			// budget is what was left of the context the muted call was asked
			// under; alarmsAsked counts the probes asked for their alarms,
			// the muted one included.
			var budget time.Duration
			var alarmsAsked atomic.Int64
			h.reconciler.Dial = memberProbeDial(h.protocol.dial, func(protocol Protocol, clientURL string) Protocol {
				probe := &hookedProtocol{Protocol: protocol}
				probe.alarms = func(context.Context, Protocol) ([]Alarm, error) {
					alarmsAsked.Add(1)
					return alarmsOf[clientURL], nil
				}
				if clientURL == muted {
					mutedCall := func(ctx context.Context, _ Protocol) (Member, error) {
						return Member{}, neverAnswers(ctx, &budget)
					}
					if tc.call == "Status" {
						probe.status = mutedCall
					} else {
						probe.alarms = func(ctx context.Context, _ Protocol) ([]Alarm, error) {
							alarmsAsked.Add(1)
							return nil, neverAnswers(ctx, &budget)
						}
					}
				}
				return probe
			})

			start := time.Now()
			_, err := h.reconciler.Reconcile(context.Background(), requestFor(cluster))
			elapsed := time.Since(start)
			if err != nil {
				t.Fatalf("a member that does not answer its %s should not fail the pass: %v", tc.call, err)
			}
			if elapsed < tc.timeout {
				t.Errorf("the pass should wait for the timeout of the call that does not answer, it took %v", elapsed)
			}
			if elapsed >= 2*tc.timeout {
				t.Errorf("the pass should end at the timeout of the call that does not answer (%v), it took %v", tc.timeout, elapsed)
			}
			if budget <= 0 || budget > tc.timeout {
				t.Errorf("the %s of a member should be asked under a context of at most %v, it had %v left", tc.call, tc.timeout, budget)
			}
			if asked := alarmsAsked.Load(); asked != int64(tc.alarms) {
				t.Errorf("%d probes should be asked their alarms, %d were", tc.alarms, asked)
			}
			stored := h.storedCluster(cluster.Namespace, cluster.Name)
			for _, member := range stored.Status.Members {
				want := tc.mutedReady || ClientURL(cluster, member.Name) != muted
				if member.Ready != want {
					t.Errorf("member %s Ready = %v, want %v", member.Name, member.Ready, want)
				}
			}
			// The alarms come from the probes that answered: the cluster's own
			// connection is asked for none.
			if stored.Status.Maintenance == nil || stored.Status.Maintenance.Alarm != "NOSPACE" {
				t.Errorf("the pass should carry the alarms the answering members reported, got maintenance %+v", stored.Status.Maintenance)
			}
			if ready := h.conditionOf(stored, etcdv1alpha1.ConditionReady); ready == nil || ready.Reason != etcdv1alpha1.ReasonEtcdAlarm {
				t.Errorf("the pass should report the alarm, got Ready %+v", ready)
			}
		})
	}
}
