// Package etcd reconciles EtcdCluster and EtcdMember objects into etcd
// clusters that behave the way etcd's protocol requires.
//
// The types in this file are the protocol contract between the reconcilers
// and the etcd cluster: Reconfiguration manages the members of a cluster,
// Authentication turns authentication on, and Maintenance reads and remedies
// the health of the cluster. The client in client.go implements the contract on
// go.etcd.io/etcd/client/v3; the reconciler tests script it with
// fakeProtocol.
package etcd

import (
	"context"
	"errors"
	"time"
)

// Member is one member of an etcd cluster as the protocol lists it, together
// with what the member itself reports when its Status RPC answers.
type Member struct {
	// ID is the ID etcd gave the member: its identity for good, which
	// survives the Pod.
	ID uint64
	// Name is the name etcd knows the member by, the name of its EtcdMember
	// once the member has started; empty before that.
	Name string
	// PeerURL is where the other members reach it.
	PeerURL string
	// ClientURL is where clients reach it; empty until the member has
	// started and announced itself.
	ClientURL string
	// Learner reports whether the member is a learner: it receives what the
	// cluster agrees on but has no vote.
	Learner bool
	// Ready reports whether the member answers the etcd protocol.
	Ready bool
	// Leader reports whether the member holds the leadership.
	Leader bool
	// RaftIndex is the committed Raft index the member reports.
	RaftIndex uint64
	// RaftAppliedIndex is the applied Raft index the member reports; a
	// lagging member has not applied what the leader committed.
	RaftAppliedIndex uint64
	// DbSize is the allocated size of the member's backend database, in
	// bytes.
	DbSize int64
	// DbSizeInUse is the logical size of the member's backend database, in
	// bytes.
	DbSizeInUse int64
	// DbSizeQuota is the member's configured backend quota, in bytes.
	DbSizeQuota int64
	// Version is the etcd version the member runs.
	Version string
}

// Alarm is one active etcd alarm: Type is NONE, NOSPACE or CORRUPT.
type Alarm struct {
	// Type is the name of the alarm type: NONE, NOSPACE or CORRUPT.
	Type string
	// MemberID is the member that raised the alarm.
	MemberID uint64
}

// Identity is how the operator proves itself to an etcd cluster: the trust
// bundle it verifies the members with and the admin certificate pair it
// presents to them.
type Identity struct {
	// CA is the PEM trust bundle: the only authority a member's certificate
	// is verified against.
	CA []byte
	// Certificate is the PEM certificate of the admin user.
	Certificate []byte
	// Key is the PEM private key of the admin certificate.
	Key []byte
}

// ErrLearnerNotReady reports that etcd refused to promote a learner because
// it is not in sync with the leader yet; a later pass tries again.
var ErrLearnerNotReady = errors.New("the learner is not in sync with the leader yet")

// Reconfiguration is the side of the protocol that manages the members of a
// cluster. Every call is idempotent enough that repeating it after a partial
// pass is safe: a member already promoted is no failure, and a member etcd
// does not know is removed already.
type Reconfiguration interface {
	// Members lists the members of the cluster as etcd knows them and
	// returns the cluster ID from the response header. It asks nothing of
	// the members themselves: what a member says of itself is Status, on a
	// protocol dialed to that member alone.
	Members(ctx context.Context) (members []Member, clusterID uint64, err error)
	// Status returns the member the protocol was dialed with as its Status
	// RPC reports it: whether it holds the leadership, and what it says of
	// its Raft progress, its database and its version. It is asked on the
	// connection the protocol holds, so a protocol dialed to one member
	// costs no handshake beyond the one its dial made. It needs no quorum
	// and no MemberList, so a cluster whose membership cannot be listed
	// (quorum lost) still reports which of its known members answer.
	Status(ctx context.Context) (Member, error)
	// AddLearner adds a member as a learner at the peer URL and returns the
	// ID etcd gave it. The caller looks the peer URL up in Members first to
	// avoid adding the same member twice.
	AddLearner(ctx context.Context, peerURL string) (uint64, error)
	// Promote turns the learner into a voter, once etcd's own catch-up check
	// accepts it. etcd returns learner-not-ready while the learner has not
	// caught up with the leader, which is ErrLearnerNotReady; a member that
	// is a voter already is no failure.
	Promote(ctx context.Context, memberID uint64) error
	// Remove takes the member out of the configuration. etcd refuses while
	// the removal would leave no majority of voters started; callers check
	// quorum first. A member etcd does not know is no failure.
	Remove(ctx context.Context, memberID uint64) error
}

// Authentication is the side of the protocol that turns authentication on.
type Authentication interface {
	// AuthEnabled reports whether the cluster authenticates its clients.
	AuthEnabled(ctx context.Context) (bool, error)
	// EnsureRootUser makes sure the user exists without a password and
	// holding the root role. A user without a password can only be assumed
	// through a certificate with that common name; repeating the call is
	// safe.
	EnsureRootUser(ctx context.Context, name string) error
	// EnableAuth turns authentication on for good: a client the cluster does
	// not know as a user is refused from then on. Repeating the call when
	// authentication is on is safe.
	EnableAuth(ctx context.Context) error
}

// Maintenance is the side of the protocol that reads and remedies the health
// of the cluster.
type Maintenance interface {
	// Alarms lists the active alarms of the cluster, each with its type name
	// and the member that raised it.
	Alarms(ctx context.Context) ([]Alarm, error)
	// Revision returns the current keyspace revision from a linearizable
	// read, the lowest revision a compaction may keep.
	Revision(ctx context.Context) (int64, error)
	// Compact compacts the keyspace through rev. A revision already compacted
	// is no failure, so repeating the call is safe.
	Compact(ctx context.Context, rev int64) error
	// Defragment reclaims the wasted space of the backend on the endpoint
	// the protocol was dialed with (the first, when there are several).
	Defragment(ctx context.Context) error
	// Disarm deactivates the named alarm type (NONE, NOSPACE or CORRUPT) on
	// the connected member; an unknown name is an error.
	Disarm(ctx context.Context, alarm string) error
	// MoveLeader asks the connected member to transfer leadership to the
	// transferee; the caller dials the leader endpoint.
	MoveLeader(ctx context.Context, transferee uint64) error
}

// Protocol is what a client to one etcd cluster offers the reconcilers: the
// membership, authentication and maintenance of the cluster, and the closing
// of what the client holds open.
type Protocol interface {
	Reconfiguration
	Authentication
	Maintenance
	Close() error
}

// DialFunc opens the protocol of the etcd cluster whose members answer on
// endpoints, as the identity: the trust bundle, and the certificate of the
// admin user. The caller closes what it returns; an error is one a retry may
// fix.
type DialFunc func(ctx context.Context, endpoints []string, identity Identity) (Protocol, error)

// protocolTimeout bounds the calls of one pass to the etcd protocol.
const protocolTimeout = 10 * time.Second
