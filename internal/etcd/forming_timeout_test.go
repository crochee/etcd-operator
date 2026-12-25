package etcd

import (
	"context"
	"errors"
	"testing"
	"time"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// formingBudget is how long a pass over a cluster etcd has never answered may
// wait for the member list: the seed Pod is still starting, so the wait is
// spent on a member that is not there, and every pass that waits it holds a
// worker of the cluster controller.
const formingBudget = 2 * time.Second

// membersDeadlineProtocol answers nothing to Members and keeps the deadline
// it was asked with.
type membersDeadlineProtocol struct {
	Protocol
	deadlines chan time.Time
}

func (p *membersDeadlineProtocol) Members(ctx context.Context) ([]Member, uint64, error) {
	deadline, _ := ctx.Deadline()
	p.deadlines <- deadline
	return nil, 0, errors.New("etcd does not answer")
}

// membersWaitOfPass runs one pass over cluster with etcd answering nothing,
// and returns how long that pass allowed etcd for its member list, counted
// from the moment the pass started.
func membersWaitOfPass(t *testing.T, h *harness, cluster *etcdv1alpha1.EtcdCluster) time.Duration {
	t.Helper()
	deadlines := make(chan time.Time, 1)
	h.reconciler.Dial = func(ctx context.Context, endpoints []string, identity Identity) (Protocol, error) {
		protocol, err := h.protocol.dial(ctx, endpoints, identity)
		if err != nil {
			return nil, err
		}
		return &membersDeadlineProtocol{Protocol: protocol, deadlines: deadlines}, nil
	}
	before := time.Now()
	h.reconcile(cluster)
	select {
	case deadline := <-deadlines:
		return deadline.Sub(before)
	default:
		t.Fatal("the pass did not ask etcd for its member list")
		return 0
	}
}

// A cluster etcd has never answered is forming: its seed Pod is starting, and
// the pass that asks etcd for the member list waits for a member that is not
// there yet. That wait holds one of the workers of the cluster controller, so
// it is short, and the pass comes back through its requeue instead.
func TestAFormingClusterWaitsOnlyBrieflyForEtcd(t *testing.T) {
	h := newHarness(t)
	cluster := h.createCluster("east", `{"version": "3.7.0", "replicas": 3}`)
	// The first pass creates the seed member; the next one asks etcd.
	h.reconcile(cluster)
	if members := h.members(cluster); len(members) != 1 {
		t.Fatalf("the first pass should leave the seed member, left %d members", len(members))
	}
	if wait := membersWaitOfPass(t, h, cluster); wait > formingBudget+time.Second {
		t.Errorf("a pass over a cluster etcd never answered should give etcd at most %v for its member list, gave %v",
			formingBudget, wait.Round(10*time.Millisecond))
	}
}

// A cluster etcd has answered is not forming: its members are running, and a
// member list that takes long is a slow cluster, not one that is not there.
// Such a pass keeps the whole wait of the protocol.
func TestAClusterThatAnsweredKeepsTheWholeWaitForEtcd(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 3)
	if wait := membersWaitOfPass(t, h, cluster); wait < protocolTimeout {
		t.Errorf("a pass over a cluster etcd has answered should give etcd the whole %v for its member list, gave %v",
			protocolTimeout, wait.Round(10*time.Millisecond))
	}
}
