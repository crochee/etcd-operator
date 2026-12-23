package etcd

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

// dialTimeout is how long the etcd client takes to settle its connection
// before its first call.
const dialTimeout = 5 * time.Second

// memberStatusTimeout bounds the Status call to one member: a member that is
// restarting cannot spend the budget of the others.
const memberStatusTimeout = 3 * time.Second

// memberAlarmTimeout bounds the Alarms call to one member: a member that
// does not answer cannot hold the alarm probe of the cluster past the
// others.
const memberAlarmTimeout = 3 * time.Second

// Dialer returns the DialFunc on go.etcd.io/etcd/client/v3: the membership,
// authentication, client users and maintenance of the etcd cluster answering
// on the endpoints, reached as the identity, with the trust bundle as the
// only authority. It is the one place the client library is used: the
// protocol operations of etcd (MemberAddAsLearner, MemberPromote, endpoint
// status, auth, alarms, maintenance) are its first-class API, and no etcdctl
// is exec'd from the operator.
func Dialer(logger *zap.Logger) DialFunc {
	return func(ctx context.Context, endpoints []string, identity Identity) (Protocol, error) {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("dialing etcd: %w", err)
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(identity.CA) {
			return nil, fmt.Errorf("the trust bundle holds no certificate")
		}
		pair, err := tls.X509KeyPair(identity.Certificate, identity.Key)
		if err != nil {
			return nil, fmt.Errorf("the admin certificate: %w", err)
		}
		client, err := clientv3.New(clientv3.Config{
			Endpoints:   endpoints,
			TLS:         &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots, Certificates: []tls.Certificate{pair}},
			DialTimeout: dialTimeout,
			Logger:      logger,
		})
		if err != nil {
			return nil, fmt.Errorf("opening the etcd client: %w", err)
		}
		return &etcdClient{client: client, endpoints: slices.Clone(endpoints)}, nil
	}
}

// etcdClient is the Protocol on a clientv3 client, remembering the
// endpoints it was dialed with for the operations that name one.
type etcdClient struct {
	client    *clientv3.Client
	endpoints []string
}

// Members lists the members of the cluster and asks each for its status: a
// member that answers is ready, one that names itself the leader leads, and
// the status fills what the member reports about its Raft progress and
// database. Only the member itself can say any of it. A member etcd has not
// seen started has no client URL and is not asked.
func (c *etcdClient) Members(ctx context.Context) ([]Member, uint64, error) {
	response, err := c.client.MemberList(ctx)
	if err != nil {
		return nil, 0, fmt.Errorf("listing the members: %w", err)
	}
	clusterID := response.Header.GetClusterId()
	members := make([]Member, len(response.Members))
	for i, listed := range response.Members {
		members[i] = Member{
			ID:        listed.ID,
			Name:      listed.Name,
			PeerURL:   firstURL(listed.PeerURLs),
			ClientURL: firstURL(listed.ClientURLs),
			Learner:   listed.IsLearner,
		}
	}
	return c.probeStatuses(ctx, members), clusterID, nil
}

// MemberStatuses probes each member's Status: see Reconfiguration.
func (c *etcdClient) MemberStatuses(ctx context.Context, members []Member) []Member {
	return c.probeStatuses(ctx, slices.Clone(members))
}

// probeStatuses runs the Status RPC of every member with a client URL beside
// the others, each with its own bounded context: a member that does not
// answer (restarting, unreachable) marks itself not ready and cannot starve
// the status of the members after it. A member that does not answer is
// simply not ready: the status is an observation, not a failure of the list.
func (c *etcdClient) probeStatuses(ctx context.Context, members []Member) []Member {
	var wg sync.WaitGroup
	for i := range members {
		members[i].Ready, members[i].Leader = false, false
		if members[i].ClientURL == "" {
			continue
		}
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			statusCtx, cancel := context.WithTimeout(ctx, memberStatusTimeout)
			defer cancel()
			state, err := c.client.Status(statusCtx, members[i].ClientURL)
			if err != nil {
				return
			}
			members[i].Ready = true
			members[i].Leader = state.Leader == state.Header.GetMemberId()
			members[i].RaftIndex = state.RaftIndex
			members[i].RaftAppliedIndex = state.RaftAppliedIndex
			members[i].DbSize = state.DbSize
			members[i].DbSizeInUse = state.DbSizeInUse
			members[i].DbSizeQuota = state.DbSizeQuota
			members[i].Version = state.Version
		}(i)
	}
	wg.Wait()
	return members
}

// AddLearner adds a member as a learner at the peer URL.
func (c *etcdClient) AddLearner(ctx context.Context, peerURL string) (uint64, error) {
	response, err := c.client.MemberAddAsLearner(ctx, []string{peerURL})
	if err != nil {
		return 0, fmt.Errorf("adding a learner at %s: %w", peerURL, err)
	}
	return response.Member.ID, nil
}

// Promote turns the learner into a voter. etcd refuses until the learner is
// in sync with the leader, which is ErrLearnerNotReady for a later pass; a
// member that is a voter already was promoted, by whoever.
func (c *etcdClient) Promote(ctx context.Context, memberID uint64) error {
	_, err := c.client.MemberPromote(ctx, memberID)
	switch {
	case err == nil, errors.Is(err, rpctypes.ErrMemberNotLearner):
		return nil
	case errors.Is(err, rpctypes.ErrMemberLearnerNotReady):
		return ErrLearnerNotReady
	}
	return fmt.Errorf("promoting member %d: %w", memberID, err)
}

// Remove takes the member out of the configuration. etcd refuses while the
// removal would leave no majority of the voters started; the callers ask the
// quorum precheck first. A member etcd does not know is out already.
func (c *etcdClient) Remove(ctx context.Context, memberID uint64) error {
	_, err := c.client.MemberRemove(ctx, memberID)
	switch {
	case err == nil, errors.Is(err, rpctypes.ErrMemberNotFound):
		return nil
	}
	return fmt.Errorf("removing member %d: %w", memberID, err)
}

// AuthEnabled reports whether the cluster authenticates its clients.
func (c *etcdClient) AuthEnabled(ctx context.Context) (bool, error) {
	status, err := c.client.AuthStatus(ctx)
	if err != nil {
		return false, fmt.Errorf("asking for the status of authentication: %w", err)
	}
	return status.Enabled, nil
}

// EnsureRootUser makes sure the user exists, without a password and with the
// root role. A user without a password is one only a certificate with that
// common name can be.
func (c *etcdClient) EnsureRootUser(ctx context.Context, name string) error {
	user, err := c.client.UserGet(ctx, name)
	switch {
	case err == nil:
	case errors.Is(err, rpctypes.ErrUserNotFound):
		options := &clientv3.UserAddOptions{NoPassword: true}
		if _, err := c.client.UserAddWithOptions(ctx, name, "", options); err != nil && !errors.Is(err, rpctypes.ErrUserAlreadyExist) {
			return fmt.Errorf("adding the user %s: %w", name, err)
		}
		user = &clientv3.AuthUserGetResponse{}
	default:
		return fmt.Errorf("reading the user %s: %w", name, err)
	}
	if !slices.Contains(user.Roles, etcdRootRole) {
		if _, err := c.client.UserGrantRole(ctx, name, etcdRootRole); err != nil {
			return fmt.Errorf("granting the root role to %s: %w", name, err)
		}
	}
	return nil
}

// EnableAuth turns authentication on.
func (c *etcdClient) EnableAuth(ctx context.Context) error {
	if _, err := c.client.AuthEnable(ctx); err != nil {
		return fmt.Errorf("turning authentication on: %w", err)
	}
	return nil
}

// Alarms lists the active alarms, each with its type name and the member
// that raised it.
func (c *etcdClient) Alarms(ctx context.Context) ([]Alarm, error) {
	response, err := c.client.AlarmList(ctx)
	if err != nil {
		return nil, fmt.Errorf("listing the alarms: %w", err)
	}
	alarms := make([]Alarm, 0, len(response.Alarms))
	for _, listed := range response.Alarms {
		alarms = append(alarms, Alarm{Type: alarmName(listed.Alarm), MemberID: listed.MemberID})
	}
	return alarms, nil
}

// Revision returns the current keyspace revision from a linearizable read: a
// Get of the key "\x00" carries the revision in its response header.
func (c *etcdClient) Revision(ctx context.Context) (int64, error) {
	response, err := c.client.Get(ctx, "\x00")
	if err != nil {
		return 0, fmt.Errorf("reading the keyspace revision: %w", err)
	}
	return response.Header.GetRevision(), nil
}

// Compact compacts the keyspace through rev. A revision already compacted is
// no failure.
func (c *etcdClient) Compact(ctx context.Context, rev int64) error {
	if _, err := c.client.Compact(ctx, rev); err != nil && !errors.Is(err, rpctypes.ErrCompacted) {
		return fmt.Errorf("compacting revision %d: %w", rev, err)
	}
	return nil
}

// Defragment reclaims the wasted space of the backend on the endpoint the
// protocol was dialed with, the first when there are several.
func (c *etcdClient) Defragment(ctx context.Context) error {
	endpoint := firstURL(c.endpoints)
	if endpoint == "" {
		return fmt.Errorf("defragmenting: the client was dialed with no endpoint")
	}
	if _, err := c.client.Defragment(ctx, endpoint); err != nil {
		return fmt.Errorf("defragmenting %s: %w", endpoint, err)
	}
	return nil
}

// Disarm deactivates the named alarm type on the connected member; an
// unknown name is an error.
func (c *etcdClient) Disarm(ctx context.Context, alarm string) error {
	alarmType, ok := alarmTypeOf(alarm)
	if !ok {
		return fmt.Errorf("disarming alarm %q: want NONE, NOSPACE or CORRUPT", alarm)
	}
	if _, err := c.client.AlarmDisarm(ctx, &clientv3.AlarmMember{Alarm: alarmType}); err != nil {
		return fmt.Errorf("disarming the %s alarm: %w", alarm, err)
	}
	return nil
}

// MoveLeader asks the connected member, which the caller dials as the
// leader, to transfer leadership to the transferee.
func (c *etcdClient) MoveLeader(ctx context.Context, transferee uint64) error {
	if _, err := c.client.MoveLeader(ctx, transferee); err != nil {
		return fmt.Errorf("moving leadership to member %d: %w", transferee, err)
	}
	return nil
}

// Close releases what the client holds open.
func (c *etcdClient) Close() error {
	if err := c.client.Close(); err != nil {
		return fmt.Errorf("closing the etcd client: %w", err)
	}
	return nil
}

// etcdRootRole is the built-in role of etcd that permits everything: the one
// a user has to hold to administer the cluster.
const etcdRootRole = "root"

// alarmName returns the protocol name of an alarm type.
func alarmName(alarm pb.AlarmType) string {
	switch alarm {
	case pb.AlarmType_NONE:
		return "NONE"
	case pb.AlarmType_NOSPACE:
		return "NOSPACE"
	case pb.AlarmType_CORRUPT:
		return "CORRUPT"
	default:
		return alarm.String()
	}
}

// alarmTypeOf returns the alarm type of the protocol name.
func alarmTypeOf(name string) (pb.AlarmType, bool) {
	switch name {
	case "NONE":
		return pb.AlarmType_NONE, true
	case "NOSPACE":
		return pb.AlarmType_NOSPACE, true
	case "CORRUPT":
		return pb.AlarmType_CORRUPT, true
	default:
		return pb.AlarmType_NONE, false
	}
}

// firstURL returns the first of the URLs, or the empty string.
func firstURL(urls []string) string {
	if len(urls) == 0 {
		return ""
	}
	return urls[0]
}

var _ Protocol = (*etcdClient)(nil)
