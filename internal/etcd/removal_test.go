package etcd

import (
	"context"
	"slices"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// removalProtocol records the protocol calls of a member removal alongside
// what the client writes, so a test can assert their relative order.
type removalProtocol struct {
	*fakeProtocol
	order *[]string
}

func (p *removalProtocol) MoveLeader(ctx context.Context, transferee uint64) error {
	*p.order = append(*p.order, "MoveLeader")
	return p.fakeProtocol.MoveLeader(ctx, transferee)
}

func (p *removalProtocol) Remove(ctx context.Context, memberID uint64) error {
	*p.order = append(*p.order, "Remove")
	return p.fakeProtocol.Remove(ctx, memberID)
}

var _ Protocol = (*removalProtocol)(nil)

// removalDelete is one Delete call the recording client saw: what the object
// carried and how it was asked to delete it.
type removalDelete struct {
	name        string
	annotations map[string]string
	propagation metav1.DeletionPropagation
}

// removalClient wraps a controller-runtime fake client and records every
// patch and delete in order, with the annotations and propagation of deletes.
func removalClient(t *testing.T, objs ...client.Object) (client.Client, *[]string, *[]removalDelete) {
	t.Helper()
	var order []string
	var deletes []removalDelete
	c := fake.NewClientBuilder().
		WithScheme(etcdScheme).
		WithObjects(objs...).
		WithInterceptorFuncs(interceptor.Funcs{
			Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				order = append(order, "patch")
				return c.Patch(ctx, obj, patch, opts...)
			},
			Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				options := &client.DeleteOptions{}
				for _, opt := range opts {
					opt.ApplyToDelete(options)
				}
				propagation := metav1.DeletionPropagation("")
				if options.PropagationPolicy != nil {
					propagation = *options.PropagationPolicy
				}
				annotations := map[string]string{}
				for key, value := range obj.GetAnnotations() {
					annotations[key] = value
				}
				deletes = append(deletes, removalDelete{name: obj.GetName(), annotations: annotations, propagation: propagation})
				order = append(order, "delete")
				return c.Delete(ctx, obj, opts...)
			},
		}).
		Build()
	return c, &order, &deletes
}

// removalFor builds a member removal over fake, c and the two views held by
// a Membership, dialing through fake and recording protocol calls in order
// when order is non-nil. Nil views stand for the cluster deletion path.
func removalFor(t *testing.T, fake *fakeProtocol, c client.Client,
	listed []Member, status []etcdv1alpha1.EtcdClusterMember, order *[]string) *memberRemoval {
	t.Helper()
	dial := fake.dial
	if order != nil {
		dial = func(ctx context.Context, endpoints []string, identity Identity) (Protocol, error) {
			if _, err := fake.dial(ctx, endpoints, identity); err != nil {
				return nil, err
			}
			return &removalProtocol{fakeProtocol: fake, order: order}, nil
		}
	}
	removal := &memberRemoval{
		dial:      dial,
		identity:  Identity{CA: []byte("ca"), Certificate: []byte("certificate"), Key: []byte("key")},
		endpoints: []string{"https://east-0:2379", "https://east-1:2379", "https://east-2:2379"},
		client:    c,
	}
	if listed != nil || status != nil {
		views := newMembership(&etcdv1alpha1.EtcdCluster{ObjectMeta: metav1.ObjectMeta{Name: "east", Namespace: "etcd-system"}}, nil, status)
		views.listed = listed
		removal.membership = views
	}
	return removal
}

// A removal the quorum precheck refuses changes nothing: no dial, no leader
// move, no protocol remove, no annotation, no delete, and both views stay as
// they were. The result carries the voter and answering counts it refused
// with.
func TestMemberRemovalRefusedLeavesNoTrace(t *testing.T) {
	ctx := context.Background()
	fake := newFakeProtocol()
	victim := Member{ID: 102, Name: "east-1", PeerURL: "https://east-1:2380", ClientURL: "https://east-1:2379", Ready: true, Leader: true}
	silent := Member{ID: 103, Name: "east-2", PeerURL: "https://east-2:2380", ClientURL: "https://east-2:2379", Ready: false}
	survivor := Member{ID: 101, Name: "east-0", PeerURL: "https://east-0:2380", ClientURL: "https://east-0:2379", Ready: true}
	fake.members = []Member{survivor, victim, silent}
	listed := slices.Clone(fake.members)
	status := []etcdv1alpha1.EtcdClusterMember{
		{Name: "east-0", MemberID: "101", State: etcdv1alpha1.EtcdMemberVoter, Ready: true},
		{Name: "east-1", MemberID: "102", State: etcdv1alpha1.EtcdMemberVoter, Ready: true},
		{Name: "east-2", MemberID: "103", State: etcdv1alpha1.EtcdMemberVoter, Ready: false},
	}
	listedBefore, statusBefore := slices.Clone(listed), slices.Clone(status)
	member := &etcdv1alpha1.EtcdMember{ObjectMeta: metav1.ObjectMeta{Name: "east-1", Namespace: "etcd-system"}}
	c, order, deletes := removalClient(t, member)
	stored := &etcdv1alpha1.EtcdMember{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(member), stored); err != nil {
		t.Fatalf("reading the EtcdMember: %v", err)
	}

	m := removalFor(t, fake, c, listed, status, order)
	result, err := m.Remove(ctx, removalTarget{member: stored, entry: &listed[1], name: "east-1", id: 102})
	if err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if result.outcome != removalRefused || result.voters != 2 || result.answering != 1 {
		t.Errorf("Remove should be refused with 2 voters and 1 answering, got %+v", result)
	}
	if len(fake.dials) != 0 || len(fake.calls) != 0 {
		t.Errorf("a refused removal should not dial or call etcd, got dials %v and calls %v", fake.dials, fake.calls)
	}
	if len(*order) != 0 || len(*deletes) != 0 {
		t.Errorf("a refused removal should not write, got order %v", *order)
	}
	got := &etcdv1alpha1.EtcdMember{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(member), got); err != nil {
		t.Fatalf("the refused member should remain: %v", err)
	}
	if got.Annotations[etcdv1alpha1.EtcdMemberRemovedAnnotation] == "true" {
		t.Error("a refused removal must not mark the member removed")
	}
	if got := m.membership.listedMembers(); !slices.Equal(got, listedBefore) {
		t.Errorf("listed view changed on a refused removal: want %v, got %v", listedBefore, got)
	}
	if got := m.membership.statusEntries(); !slices.Equal(got, statusBefore) {
		t.Errorf("status members changed on a refused removal: want %v, got %v", statusBefore, got)
	}
}

// A successful removal moves leadership away first (dialing the leader's
// client URL), removes the member through the protocol, marks the EtcdMember
// removed, deletes it with foreground propagation, and drops it from both
// views.
func TestMemberRemovalMovesLeaderThenRemovesThenMarksAndDeletes(t *testing.T) {
	ctx := context.Background()
	fake := newFakeProtocol()
	victim := Member{ID: 102, Name: "east-1", PeerURL: "https://east-1:2380", ClientURL: "https://east-1:2379", Ready: true, Leader: true}
	survivor := Member{ID: 101, Name: "east-0", PeerURL: "https://east-0:2380", ClientURL: "https://east-0:2379", Ready: true}
	third := Member{ID: 103, Name: "east-2", PeerURL: "https://east-2:2380", ClientURL: "https://east-2:2379", Ready: true}
	fake.members = []Member{survivor, victim, third}
	listed := slices.Clone(fake.members)
	status := []etcdv1alpha1.EtcdClusterMember{
		{Name: "east-0", MemberID: "101", State: etcdv1alpha1.EtcdMemberVoter, Ready: true},
		{Name: "east-1", MemberID: "102", State: etcdv1alpha1.EtcdMemberVoter, Ready: true},
		{Name: "east-2", MemberID: "103", State: etcdv1alpha1.EtcdMemberVoter, Ready: true},
	}
	member := &etcdv1alpha1.EtcdMember{ObjectMeta: metav1.ObjectMeta{Name: "east-1", Namespace: "etcd-system"}}
	c, order, deletes := removalClient(t, member)
	stored := &etcdv1alpha1.EtcdMember{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(member), stored); err != nil {
		t.Fatalf("reading the EtcdMember: %v", err)
	}

	m := removalFor(t, fake, c, listed, status, order)
	result, err := m.Remove(ctx, removalTarget{member: stored, entry: &listed[1], name: "east-1", id: 102})
	if err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if result.outcome != removalDone {
		t.Errorf("Remove should complete, got %+v", result)
	}
	wantOrder := []string{"MoveLeader", "Remove", "patch", "delete"}
	if !slices.Equal(*order, wantOrder) {
		t.Errorf("removal order: want %v, got %v", wantOrder, *order)
	}
	if len(fake.dials) != 2 {
		t.Fatalf("the removal should dial the leader and the cluster endpoints, got %v", fake.dials)
	}
	if !slices.Equal(fake.dials[0].Endpoints, []string{victim.ClientURL}) {
		t.Errorf("the leader move should dial the leader %s, got %v", victim.ClientURL, fake.dials[0].Endpoints)
	}
	if want := []string{"https://east-0:2379", "https://east-1:2379", "https://east-2:2379"}; !slices.Equal(fake.dials[1].Endpoints, want) {
		t.Errorf("the removal should dial the cluster endpoints %v, got %v", want, fake.dials[1].Endpoints)
	}
	if len(*deletes) != 1 {
		t.Fatalf("the member should be deleted once, got %v", *deletes)
	}
	if (*deletes)[0].annotations[etcdv1alpha1.EtcdMemberRemovedAnnotation] != "true" {
		t.Errorf("the member should be marked removed before deletion, got annotations %v", (*deletes)[0].annotations)
	}
	if (*deletes)[0].propagation != metav1.DeletePropagationForeground {
		t.Errorf("the member should be deleted with foreground propagation, got %q", (*deletes)[0].propagation)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(member), &etcdv1alpha1.EtcdMember{}); !apierrors.IsNotFound(err) {
		t.Errorf("the EtcdMember should be deleted, got %v", err)
	}
	if got := m.membership.listedMembers(); len(got) != 2 || got[0].ID != 101 || got[1].ID != 103 {
		t.Errorf("the listed view should drop member 102, got %v", got)
	}
	if got := m.membership.statusEntries(); len(got) != 2 || got[0].Name != "east-0" || got[1].Name != "east-2" {
		t.Errorf("the status members should drop east-1, got %v", got)
	}
}

// An EtcdMember etcd does not list skips the protocol entirely and is still
// marked and foreground-deleted, and the status view drops it by name even
// when the status carries another member ID.
func TestMemberRemovalNotListedSkipsProtocol(t *testing.T) {
	ctx := context.Background()
	fake := newFakeProtocol()
	survivor := Member{ID: 101, Name: "east-0", PeerURL: "https://east-0:2380", ClientURL: "https://east-0:2379", Ready: true}
	fake.members = []Member{survivor}
	listed := slices.Clone(fake.members)
	status := []etcdv1alpha1.EtcdClusterMember{
		{Name: "east-0", MemberID: "101", State: etcdv1alpha1.EtcdMemberVoter, Ready: true},
		{Name: "east-1", MemberID: "999", State: etcdv1alpha1.EtcdMemberVoter, Ready: true},
	}
	member := &etcdv1alpha1.EtcdMember{ObjectMeta: metav1.ObjectMeta{Name: "east-1", Namespace: "etcd-system"}}
	c, order, deletes := removalClient(t, member)
	stored := &etcdv1alpha1.EtcdMember{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(member), stored); err != nil {
		t.Fatalf("reading the EtcdMember: %v", err)
	}

	m := removalFor(t, fake, c, listed, status, order)
	result, err := m.Remove(ctx, removalTarget{member: stored, name: "east-1"})
	if err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if result.outcome != removalDone {
		t.Errorf("Remove should complete, got %+v", result)
	}
	if len(fake.dials) != 0 || len(fake.calls) != 0 {
		t.Errorf("an unlisted member should skip the protocol, got dials %v and calls %v", fake.dials, fake.calls)
	}
	wantOrder := []string{"patch", "delete"}
	if !slices.Equal(*order, wantOrder) {
		t.Errorf("unlisted removal order: want %v, got %v", wantOrder, *order)
	}
	if len(*deletes) != 1 || (*deletes)[0].propagation != metav1.DeletePropagationForeground {
		t.Errorf("the unlisted member should be foreground-deleted, got %v", *deletes)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(member), &etcdv1alpha1.EtcdMember{}); !apierrors.IsNotFound(err) {
		t.Errorf("the EtcdMember should be deleted, got %v", err)
	}
	if got := m.membership.listedMembers(); len(got) != 1 || got[0].ID != 101 {
		t.Errorf("the listed view should stay as it was, got %v", got)
	}
	if got := m.membership.statusEntries(); len(got) != 1 || got[0].Name != "east-0" {
		t.Errorf("the status view should drop east-1 by name, got %v", got)
	}
}

// An EtcdMember already being deleted is marked removed but not deleted
// again: its finalizer and the member controller finish the cleanup.
func TestMemberRemovalAlreadyDeletingIsNotDeleted(t *testing.T) {
	ctx := context.Background()
	fake := newFakeProtocol()
	listed := []Member{}
	status := []etcdv1alpha1.EtcdClusterMember{
		{Name: "east-1", MemberID: "102", State: etcdv1alpha1.EtcdMemberVoter, Ready: false},
	}
	member := &etcdv1alpha1.EtcdMember{ObjectMeta: metav1.ObjectMeta{
		Name: "east-1", Namespace: "etcd-system", Finalizers: []string{etcdv1alpha1.EtcdMemberFinalizer},
	}}
	c, order, deletes := removalClient(t, member)
	if err := c.Delete(ctx, member); err != nil {
		t.Fatalf("starting the member deletion: %v", err)
	}
	stored := &etcdv1alpha1.EtcdMember{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(member), stored); err != nil {
		t.Fatalf("reading the terminating EtcdMember: %v", err)
	}
	if stored.DeletionTimestamp.IsZero() {
		t.Fatal("the member should carry a deletion timestamp")
	}
	*order, *deletes = nil, nil

	m := removalFor(t, fake, c, listed, status, order)
	result, err := m.Remove(ctx, removalTarget{member: stored, name: "east-1"})
	if err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if result.outcome != removalDone {
		t.Errorf("Remove should complete, got %+v", result)
	}
	if want := []string{"patch"}; !slices.Equal(*order, want) {
		t.Errorf("a deleting member should only be marked, want %v, got %v", want, *order)
	}
	if len(*deletes) != 0 {
		t.Errorf("a deleting member must not be deleted again, got %v", *deletes)
	}
	got := &etcdv1alpha1.EtcdMember{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(member), got); err != nil {
		t.Fatalf("the deleting member should remain: %v", err)
	}
	if got.Annotations[etcdv1alpha1.EtcdMemberRemovedAnnotation] != "true" {
		t.Error("the deleting member should be marked removed from etcd")
	}
	if got.DeletionTimestamp.IsZero() {
		t.Error("the deleting member should keep its deletion timestamp")
	}
	if got := m.membership.statusEntries(); len(got) != 0 {
		t.Errorf("the status view should drop the member, got %v", got)
	}
}

// A ghost etcd lists without an EtcdMember leaves through the same removal:
// the protocol removes it, no CR is touched, and both views drop it by its
// member ID.
func TestMemberRemovalGhostUpdatesBothViews(t *testing.T) {
	ctx := context.Background()
	fake := newFakeProtocol()
	survivor := Member{ID: 101, Name: "east-0", PeerURL: "https://east-0:2380", ClientURL: "https://east-0:2379", Ready: true}
	ghost := Member{ID: 177, PeerURL: "https://old-member:2380", Ready: true}
	fake.members = []Member{survivor, ghost}
	listed := slices.Clone(fake.members)
	status := []etcdv1alpha1.EtcdClusterMember{
		{Name: "east-0", MemberID: "101", State: etcdv1alpha1.EtcdMemberVoter, Ready: true},
		{Name: "ghost-host", MemberID: "177", State: etcdv1alpha1.EtcdMemberVoter, Ready: true},
	}
	c, order, deletes := removalClient(t)

	m := removalFor(t, fake, c, listed, status, order)
	result, err := m.Remove(ctx, removalTarget{entry: &listed[1], id: 177})
	if err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if result.outcome != removalDone {
		t.Errorf("Remove should complete, got %+v", result)
	}
	if want := []string{"Remove"}; !slices.Equal(*order, want) {
		t.Errorf("a ghost should only call the protocol and touch no CR, want %v, got %v", want, *order)
	}
	if len(*deletes) != 0 {
		t.Errorf("a ghost has no CR to delete, got %v", *deletes)
	}
	if len(fake.members) != 1 || fake.members[0].ID != 101 {
		t.Errorf("the ghost should be removed from etcd, got %v", fake.members)
	}
	if got := m.membership.listedMembers(); len(got) != 1 || got[0].ID != 101 {
		t.Errorf("the listed view should drop the ghost by ID, got %v", got)
	}
	if got := m.membership.statusEntries(); len(got) != 1 || got[0].Name != "east-0" {
		t.Errorf("the status view should drop the ghost by member ID, got %v", got)
	}
}

// The listed view drops the member by its member ID even when the name etcd
// lists differs from the target's name.
func TestMemberRemovalRemovesListedViewByMemberID(t *testing.T) {
	ctx := context.Background()
	fake := newFakeProtocol()
	survivor := Member{ID: 101, Name: "east-0", PeerURL: "https://east-0:2380", ClientURL: "https://east-0:2379", Ready: true}
	oldName := Member{ID: 102, Name: "old-name", PeerURL: "https://east-1:2380", ClientURL: "https://east-1:2379", Ready: true}
	fake.members = []Member{survivor, oldName}
	listed := []Member{
		{ID: 101, Name: "east-0", PeerURL: "https://east-0:2380", ClientURL: "https://east-0:2379", Ready: true},
		{ID: 102, Name: "new-name", PeerURL: "https://east-1:2380", ClientURL: "https://east-1:2379", Ready: true},
	}
	status := []etcdv1alpha1.EtcdClusterMember{
		{Name: "east-0", MemberID: "101", State: etcdv1alpha1.EtcdMemberVoter, Ready: true},
		{Name: "new-name", MemberID: "102", State: etcdv1alpha1.EtcdMemberVoter, Ready: true},
	}
	c, order, _ := removalClient(t)

	m := removalFor(t, fake, c, listed, status, order)
	if _, err := m.Remove(ctx, removalTarget{entry: &listed[1], name: "east-1", id: 102}); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if got := m.membership.listedMembers(); len(got) != 1 || got[0].ID != 101 {
		t.Errorf("the listed view should drop member 102 by ID, got %v", got)
	}
	if got := m.membership.statusEntries(); len(got) != 1 || got[0].Name != "east-0" {
		t.Errorf("the status view should drop east-1 by member ID, got %v", got)
	}
}

// A stop takes the member out without touching etcd: the EtcdMember is marked
// removed, deleted with foreground propagation, and dropped from both
// membership views.
func TestMemberRemovalStopNeverCallsEtcdMarksDeletesAndUpdatesViews(t *testing.T) {
	ctx := context.Background()
	fake := newFakeProtocol()
	survivor := Member{ID: 101, Name: "east-0", PeerURL: "https://east-0:2380", ClientURL: "https://east-0:2379", Ready: true}
	victim := Member{ID: 102, Name: "east-1", PeerURL: "https://east-1:2380", ClientURL: "https://east-1:2379", Ready: true}
	fake.members = []Member{survivor, victim}
	listed := slices.Clone(fake.members)
	status := []etcdv1alpha1.EtcdClusterMember{
		{Name: "east-0", MemberID: "101", State: etcdv1alpha1.EtcdMemberVoter, Ready: true},
		{Name: "east-1", MemberID: "102", State: etcdv1alpha1.EtcdMemberVoter, Ready: true},
	}
	member := &etcdv1alpha1.EtcdMember{ObjectMeta: metav1.ObjectMeta{Name: "east-1", Namespace: "etcd-system"}}
	c, order, deletes := removalClient(t, member)
	stored := &etcdv1alpha1.EtcdMember{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(member), stored); err != nil {
		t.Fatalf("reading the EtcdMember: %v", err)
	}

	m := removalFor(t, fake, c, listed, status, order)
	if err := m.Stop(ctx, removalTargetOfMember(stored, &listed[1])); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if len(fake.dials) != 0 || len(fake.calls) != 0 {
		t.Errorf("a stop should not dial or call etcd, got dials %v and calls %v", fake.dials, fake.calls)
	}
	if want := []string{"patch", "delete"}; !slices.Equal(*order, want) {
		t.Errorf("stop order: want %v, got %v", want, *order)
	}
	if len(*deletes) != 1 {
		t.Fatalf("the member should be deleted once, got %v", *deletes)
	}
	if (*deletes)[0].annotations[etcdv1alpha1.EtcdMemberRemovedAnnotation] != "true" {
		t.Errorf("the member should be marked removed before deletion, got annotations %v", (*deletes)[0].annotations)
	}
	if (*deletes)[0].propagation != metav1.DeletePropagationForeground {
		t.Errorf("the member should be deleted with foreground propagation, got %q", (*deletes)[0].propagation)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(member), &etcdv1alpha1.EtcdMember{}); !apierrors.IsNotFound(err) {
		t.Errorf("the EtcdMember should be deleted, got %v", err)
	}
	if got := m.membership.listedMembers(); len(got) != 1 || got[0].ID != 101 {
		t.Errorf("the listed view should drop member 102, got %v", got)
	}
	if got := m.membership.statusEntries(); len(got) != 1 || got[0].Name != "east-0" {
		t.Errorf("the status view should drop east-1, got %v", got)
	}
}

// An EtcdMember already being deleted is marked removed by a stop but not
// deleted again: its finalizer and the member controller finish the cleanup.
func TestMemberRemovalStopAlreadyDeletingIsNotDeleted(t *testing.T) {
	ctx := context.Background()
	fake := newFakeProtocol()
	listed := []Member{}
	status := []etcdv1alpha1.EtcdClusterMember{
		{Name: "east-1", MemberID: "102", State: etcdv1alpha1.EtcdMemberVoter, Ready: false},
	}
	member := &etcdv1alpha1.EtcdMember{ObjectMeta: metav1.ObjectMeta{
		Name: "east-1", Namespace: "etcd-system", Finalizers: []string{etcdv1alpha1.EtcdMemberFinalizer},
	}}
	c, order, deletes := removalClient(t, member)
	if err := c.Delete(ctx, member); err != nil {
		t.Fatalf("starting the member deletion: %v", err)
	}
	stored := &etcdv1alpha1.EtcdMember{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(member), stored); err != nil {
		t.Fatalf("reading the terminating EtcdMember: %v", err)
	}
	*order, *deletes = nil, nil

	m := removalFor(t, fake, c, listed, status, order)
	if err := m.Stop(ctx, removalTargetOfMember(stored, nil)); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if len(fake.dials) != 0 || len(fake.calls) != 0 {
		t.Errorf("a stop should not dial or call etcd, got dials %v and calls %v", fake.dials, fake.calls)
	}
	if want := []string{"patch"}; !slices.Equal(*order, want) {
		t.Errorf("a deleting member should only be marked, want %v, got %v", want, *order)
	}
	if len(*deletes) != 0 {
		t.Errorf("a deleting member must not be deleted again, got %v", *deletes)
	}
	got := &etcdv1alpha1.EtcdMember{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(member), got); err != nil {
		t.Fatalf("the deleting member should remain: %v", err)
	}
	if got.Annotations[etcdv1alpha1.EtcdMemberRemovedAnnotation] != "true" {
		t.Error("the deleting member should be marked removed")
	}
	if got := m.membership.statusEntries(); len(got) != 0 {
		t.Errorf("the status view should drop the member, got %v", got)
	}
}

// A stop without membership views (the EtcdCluster deletion path has no pass
// views) still marks and deletes the member and tolerates the nil views.
func TestMemberRemovalStopToleratesNilViews(t *testing.T) {
	ctx := context.Background()
	fake := newFakeProtocol()
	member := &etcdv1alpha1.EtcdMember{ObjectMeta: metav1.ObjectMeta{Name: "east-1", Namespace: "etcd-system"}}
	c, order, deletes := removalClient(t, member)
	stored := &etcdv1alpha1.EtcdMember{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(member), stored); err != nil {
		t.Fatalf("reading the EtcdMember: %v", err)
	}

	m := removalFor(t, fake, c, nil, nil, order)
	if err := m.Stop(ctx, removalTargetOfMember(stored, nil)); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if len(fake.dials) != 0 || len(fake.calls) != 0 {
		t.Errorf("a stop should not dial or call etcd, got dials %v and calls %v", fake.dials, fake.calls)
	}
	if want := []string{"patch", "delete"}; !slices.Equal(*order, want) {
		t.Errorf("stop order: want %v, got %v", want, *order)
	}
	if len(*deletes) != 1 || (*deletes)[0].propagation != metav1.DeletePropagationForeground {
		t.Errorf("the member should be foreground-deleted, got %v", *deletes)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(member), &etcdv1alpha1.EtcdMember{}); !apierrors.IsNotFound(err) {
		t.Errorf("the EtcdMember should be deleted, got %v", err)
	}
}
