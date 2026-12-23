package etcd

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// alarmBarrierWait is how long a probe waits for the other probes of the
// cluster: asked one after the other, each times out alone.
const alarmBarrierWait = 2 * memberAlarmTimeout

var errNoOtherProbe = errors.New("the other alarm probes of the members are not in flight")

// alarmBarrier holds the alarm probe of every member until want of them are
// in flight at once, then lets them all through, and remembers whether that
// ever happened. A probe that is not released gives up when its context ends
// or after alarmBarrierWait.
type alarmBarrier struct {
	want    int
	release chan struct{}
	mu      sync.Mutex
	probes  int
	waiting int
	filled  bool
}

func newAlarmBarrier(want int) *alarmBarrier {
	return &alarmBarrier{want: want, release: make(chan struct{})}
}

// ask is the Alarms answer of the probe of one member.
func (b *alarmBarrier) ask(ctx context.Context, _ string) ([]Alarm, error) {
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
	timer := time.NewTimer(alarmBarrierWait)
	defer timer.Stop()
	select {
	case <-b.release:
		return nil, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-timer.C:
		return nil, errNoOtherProbe
	}
}

// state returns whether the barrier was ever filled and how many probes
// asked.
func (b *alarmBarrier) state() (filled bool, probes int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.filled, b.probes
}

// memberProbeDial wraps dial so that the alarm probe of one member — a dial
// on the client URL of that member alone — has its Alarms answered by ask
// instead of etcd. Every other dial, the cluster-wide one first, goes to
// dial untouched.
func memberProbeDial(dial DialFunc, ask func(ctx context.Context, clientURL string) ([]Alarm, error)) DialFunc {
	return func(ctx context.Context, endpoints []string, identity Identity) (Protocol, error) {
		protocol, err := dial(ctx, endpoints, identity)
		if err != nil || len(endpoints) != 1 {
			return protocol, err
		}
		return &probedProtocol{Protocol: protocol, ask: ask, clientURL: endpoints[0]}, nil
	}
}

// probedProtocol is the protocol of one member, with its Alarms answered by
// the test.
type probedProtocol struct {
	Protocol
	ask       func(ctx context.Context, clientURL string) ([]Alarm, error)
	clientURL string
}

func (p *probedProtocol) Alarms(ctx context.Context) ([]Alarm, error) {
	return p.ask(ctx, p.clientURL)
}

// The alarm probes of the members run at once: each probe waits until every
// probe of the cluster is in flight, and a pass that asks the members one
// after the other never fills the barrier.
func TestAlarmProbesOfTheMembersRunAtOnce(t *testing.T) {
	h := newHarness(t)
	cluster, members := h.readyCluster("east", 3)
	barrier := newAlarmBarrier(len(members))
	h.reconciler.Dial = memberProbeDial(h.protocol.dial, barrier.ask)

	h.reconcile(cluster)

	filled, probes := barrier.state()
	if !filled {
		t.Fatalf("the %d alarm probes of the members were never in flight at once (%d probes asked)", len(members), probes)
	}
	if probes != len(members) {
		t.Errorf("every member should be probed once, want %d probes got %d", len(members), probes)
	}
}

// An alarm probe that never answers costs the pass its own timeout and no
// more: the pass ends once that member's timeout is over, and the alarms it
// carries are the ones the other members reported.
func TestAlarmProbeThatNeverAnswersEndsAtItsTimeout(t *testing.T) {
	h := newHarness(t)
	cluster, members := h.readyCluster("east", 3)
	muted := ClientURL(cluster, memberByName(t, members, "east-0").Name)
	alarmsOf := map[string][]Alarm{}
	for _, member := range members {
		alarmsOf[ClientURL(cluster, member.Name)] = []Alarm{{Type: "NOSPACE", MemberID: h.memberIDOf(cluster, member.Name)}}
	}
	// budget is what was left of the context the muted probe was asked under.
	var budget time.Duration
	h.reconciler.Dial = memberProbeDial(h.protocol.dial, func(ctx context.Context, clientURL string) ([]Alarm, error) {
		if clientURL == muted {
			deadline, ok := ctx.Deadline()
			if ok {
				budget = time.Until(deadline)
			}
			// Never answers, until its context ends.
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return alarmsOf[clientURL], nil
	})

	start := time.Now()
	_, err := h.reconciler.Reconcile(context.Background(), requestFor(cluster))
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("a member that does not answer its alarms should not fail the pass: %v", err)
	}
	if elapsed < memberAlarmTimeout {
		t.Errorf("the pass should wait for the timeout of the probe that does not answer, it took %v", elapsed)
	}
	if elapsed >= 2*memberAlarmTimeout {
		t.Errorf("the pass should end at the timeout of the probe that does not answer (%v), it took %v", memberAlarmTimeout, elapsed)
	}
	if budget <= 0 || budget > memberAlarmTimeout {
		t.Errorf("the probe of a member should be asked under a context of at most %v, it had %v left", memberAlarmTimeout, budget)
	}
	// The cluster-wide connection reports no alarm here: what the pass
	// carries comes from the probes that answered.
	stored := h.storedCluster(cluster.Namespace, cluster.Name)
	if stored.Status.Maintenance == nil || stored.Status.Maintenance.Alarm != "NOSPACE" {
		t.Errorf("the pass should carry the alarms the answering members reported, got maintenance %+v", stored.Status.Maintenance)
	}
	if ready := h.conditionOf(stored, etcdv1alpha1.ConditionReady); ready == nil || ready.Reason != etcdv1alpha1.ReasonEtcdAlarm {
		t.Errorf("the pass should report the alarm, got Ready %+v", ready)
	}
}
