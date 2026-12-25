package etcd

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
)

// dialRecord is one dial the fake handed itself out for: the endpoints and
// the identity the caller asked for.
type dialRecord struct {
	Endpoints []string
	Identity  Identity
}

// fakeProtocol is the etcd protocol as a test scripts it: the members,
// cluster ID, alarms, revision, authentication and client users it holds,
// recording every call and failing the calls it is told to fail. Every dial
// hands out a view of the one fake. It is safe for concurrent use: a
// reconciler may dial several protocols at once.
type fakeProtocol struct {
	mu          sync.Mutex
	members     []Member
	clusterID   uint64
	alarms      []Alarm
	revision    int64
	authEnabled bool
	// failures are what a call returns instead of succeeding, by the name of
	// the method.
	failures map[string]error
	// calls are the names of the methods called, in order.
	calls []string
	// nextID is the ID the next added member gets; the first one is 1001.
	nextID uint64
	// listedPeerURLRefused makes AddLearner at a peer URL the fake already
	// lists fail, the error etcd 3.7 returns; left off, the fake accepts it
	// and lists a second entry at the URL. refusedLearners counts the adds
	// that were refused.
	listedPeerURLRefused bool
	refusedLearners      atomic.Int64
	// dials records the endpoints and identity of every dial.
	dials []dialRecord
}

// newFakeProtocol returns a fake whose first added member gets the ID 1001.
func newFakeProtocol() *fakeProtocol {
	return &fakeProtocol{failures: map[string]error{}, nextID: 1000}
}

// dial returns a DialFunc handing out a view of the fake that knows the
// endpoint it was dialed to, recording the endpoints and the identity of
// every dial.
func (f *fakeProtocol) dial(ctx context.Context, endpoints []string, identity Identity) (Protocol, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dials = append(f.dials, dialRecord{
		Endpoints: slices.Clone(endpoints),
		Identity: Identity{
			CA:          slices.Clone(identity.CA),
			Certificate: slices.Clone(identity.Certificate),
			Key:         slices.Clone(identity.Key),
		},
	})
	if err := f.failures["Dial"]; err != nil {
		return nil, err
	}
	return &dialedFake{fakeProtocol: f, endpoint: firstURL(endpoints)}, nil
}

// mark records the call of the method and returns the scripted failure, if
// any.
func (f *fakeProtocol) mark(method string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, method)
	return f.failures[method]
}

// Members lists what the test set, with the cluster ID.
func (f *fakeProtocol) Members(ctx context.Context) ([]Member, uint64, error) {
	if err := f.mark("Members"); err != nil {
		return nil, 0, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.members), f.clusterID, nil
}

// Status answers nothing: only a dial knows the member to answer for, see
// dialedFake.
func (f *fakeProtocol) Status(context.Context) (Member, error) {
	return Member{}, errors.New("the fake answers a Status only through a dial to a member")
}

// dialedFake is the fake as one dial hands it out: the fake every dial
// shares, so the calls and the scripted failures stay in one place, knowing
// the endpoint it was dialed to.
type dialedFake struct {
	*fakeProtocol
	endpoint string
}

// Status answers for the member the endpoint names, as the test set it: the
// first DNS label of the client URL, https://<member>.<cluster>.<ns>.svc:2379.
// A member that is not Ready answers nothing, as a member that is down does
// not; the fake does not model one that is slow on its own.
func (f *dialedFake) Status(ctx context.Context) (Member, error) {
	if err := ctx.Err(); err != nil {
		return Member{}, err
	}
	if err := f.mark("Status"); err != nil {
		return Member{}, err
	}
	name := dnsLabel(f.endpoint)
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, member := range f.members {
		if member.Ready && named(member, name) {
			return member, nil
		}
	}
	return Member{}, fmt.Errorf("member %s does not answer its status", name)
}

// refusingAListedPeerURL makes the fake refuse an AddLearner at a peer URL it
// already lists, as etcd 3.7 does: the member list it validates the change
// against holds the peer URL, and the client gets rpctypes.ErrPeerURLExist —
// FailedPrecondition, "etcdserver: Peer URLs already exists". Left off, the
// fake accepts the second add and lists a second entry at the URL: both are
// what two passes adding one member as a learner at once can leave behind.
func (f *fakeProtocol) refusingAListedPeerURL() *fakeProtocol {
	f.listedPeerURLRefused = true
	return f
}

// AddLearner adds the member to what the fake lists, as a learner that does
// not answer yet and has no name: that is what etcd lists before it starts.
func (f *fakeProtocol) AddLearner(ctx context.Context, peerURL string) (uint64, error) {
	if err := f.mark("AddLearner"); err != nil {
		return 0, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.listedPeerURLRefused && slices.ContainsFunc(f.members, func(member Member) bool { return member.PeerURL == peerURL }) {
		f.refusedLearners.Add(1)
		return 0, rpctypes.ErrPeerURLExist
	}
	f.nextID++
	f.members = append(f.members, Member{ID: f.nextID, PeerURL: peerURL, Learner: true})
	return f.nextID, nil
}

// Promote turns the learner into a voter.
func (f *fakeProtocol) Promote(ctx context.Context, memberID uint64) error {
	if err := f.mark("Promote"); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := range f.members {
		if f.members[i].ID == memberID {
			f.members[i].Learner = false
		}
	}
	return nil
}

// Remove takes the member out of what the fake lists.
func (f *fakeProtocol) Remove(ctx context.Context, memberID uint64) error {
	if err := f.mark("Remove"); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.members = slices.DeleteFunc(f.members, func(member Member) bool { return member.ID == memberID })
	return nil
}

// AuthEnabled reports what the test set, or turned on.
func (f *fakeProtocol) AuthEnabled(ctx context.Context) (bool, error) {
	if err := f.mark("AuthEnabled"); err != nil {
		return false, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.authEnabled, nil
}

// EnsureRootUser records the root user.
func (f *fakeProtocol) EnsureRootUser(ctx context.Context, name string) error {
	return f.mark("EnsureRootUser")
}

// EnableAuth turns authentication on.
func (f *fakeProtocol) EnableAuth(ctx context.Context) error {
	if err := f.mark("EnableAuth"); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.authEnabled = true
	return nil
}

// Alarms lists what the test set, less the alarms disarmed since.
func (f *fakeProtocol) Alarms(ctx context.Context) ([]Alarm, error) {
	if err := f.mark("Alarms"); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.alarms), nil
}

// Revision returns what the test set.
func (f *fakeProtocol) Revision(ctx context.Context) (int64, error) {
	if err := f.mark("Revision"); err != nil {
		return 0, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.revision, nil
}

// Compact records the compaction.
func (f *fakeProtocol) Compact(ctx context.Context, rev int64) error {
	return f.mark("Compact")
}

// Defragment records the defragmentation.
func (f *fakeProtocol) Defragment(ctx context.Context) error {
	return f.mark("Defragment")
}

// Disarm records the disarm and removes the matching alarm, if any.
func (f *fakeProtocol) Disarm(ctx context.Context, alarm string) error {
	if err := f.mark("Disarm"); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.alarms = slices.DeleteFunc(f.alarms, func(active Alarm) bool { return active.Type == alarm })
	return nil
}

// MoveLeader records the transfer and makes the transferee the leader when
// the fake lists it.
func (f *fakeProtocol) MoveLeader(ctx context.Context, transferee uint64) error {
	if err := f.mark("MoveLeader"); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if !slices.ContainsFunc(f.members, func(member Member) bool { return member.ID == transferee }) {
		return nil
	}
	for i := range f.members {
		f.members[i].Leader = f.members[i].ID == transferee
	}
	return nil
}

// Close records the closing of the client.
func (f *fakeProtocol) Close() error { return f.mark("Close") }

// named reports whether the member is the one a client URL's first DNS label
// names: by its name, or by its own client URL when the test left it
// nameless.
func named(member Member, name string) bool {
	if member.Name != "" {
		return member.Name == name
	}
	return dnsLabel(member.ClientURL) == name
}

// dnsLabel returns the first DNS label of the host of a URL: the name of the
// member a client URL reaches.
func dnsLabel(url string) string {
	label, _, _ := strings.Cut(strings.TrimPrefix(url, "https://"), ".")
	return label
}

var (
	_ Protocol = (*fakeProtocol)(nil)
	_ Protocol = (*dialedFake)(nil)
	_ Protocol = (*poolClient)(nil)
)
