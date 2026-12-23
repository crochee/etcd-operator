package etcd

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// The tests in this file drive the clientv3 implementation against a fake
// etcd: gRPC servers speaking the protocol of etcd on the loopback, over
// TLS, each standing for one member. They prove the mapping between the
// Protocol and the RPCs of etcd; what etcd makes of them is for kind.

// fakeCluster is what the members of the fake etcd share: the members, the
// cluster ID and revision, the users, whether authentication is on, whether a
// learner is in sync, the alarms, the compaction mark, the leader, and the
// calls made on any of them, the client picking the member on its own.
type fakeCluster struct {
	mu               sync.Mutex
	members          []*pb.Member
	nextID           uint64
	clusterID        uint64
	revision         int64
	compactedThrough int64
	authEnabled      bool
	users            map[string][]string
	alarms           []*pb.AlarmMember
	inSync           bool
	leaderID         uint64
	calls            []string
}

// record keeps a call the cluster was asked.
func (c *fakeCluster) record(name string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, name)
}

// asked returns the calls made on the cluster since the mark.
func (c *fakeCluster) asked(since int) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.calls[since:])
}

// fakeMember is one member of the fake etcd: a gRPC server of its own ID,
// answering or not, holding the status it reports.
type fakeMember struct {
	pb.UnimplementedClusterServer
	pb.UnimplementedAuthServer
	pb.UnimplementedMaintenanceServer
	pb.UnimplementedKVServer
	cluster          *fakeCluster
	id               uint64
	answering        bool
	url              string
	version          string
	raftIndex        uint64
	raftAppliedIndex uint64
	dbSize           int64
	dbSizeInUse      int64
	dbSizeQuota      int64
	// statusBlocks makes Status wait for the context to end, standing for a
	// member restarting and not answering yet.
	statusBlocks bool
	// accepted counts the connections the member accepted: each one is a TLS
	// handshake a client made.
	accepted atomic.Int64
}

// handshakes is how many connections clients opened to the member.
func (m *fakeMember) handshakes() int64 { return m.accepted.Load() }

// handshakesListener counts the connections accepted on the listener under
// it: gRPC opens one per connection a client dials.
type handshakesListener struct {
	net.Listener
	accepted *atomic.Int64
}

func (l *handshakesListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err == nil {
		l.accepted.Add(1)
	}
	return conn, err
}

// fakeEtcd is a fake etcd of two members: the first answers and leads, the
// second is listed but does not answer its status.
type fakeEtcd struct {
	cluster   *fakeCluster
	members   []*fakeMember
	endpoints []string
	// material is what the client identifies with, and the servers.
	material tlsMaterial
}

// startFakeEtcd starts the fake.
func startFakeEtcd(t *testing.T) *fakeEtcd {
	t.Helper()
	material := newTLSMaterial(t)
	cluster := &fakeCluster{
		nextID:    2,
		clusterID: 42,
		revision:  100,
		users:     map[string][]string{},
		leaderID:  1,
	}
	fake := &fakeEtcd{cluster: cluster, material: material}
	for i, member := range []*fakeMember{
		{
			id: 1, answering: true, cluster: cluster, version: "3.7.0",
			raftIndex: 12, raftAppliedIndex: 11, dbSize: 4096, dbSizeInUse: 2048, dbSizeQuota: 1 << 30,
		},
		{id: 2, answering: false, cluster: cluster},
	} {
		name := []string{"alpha", "beta"}[i]
		endpoint := member.serve(t, material.serverTLS)
		cluster.members = append(cluster.members, &pb.Member{ID: member.id, Name: name,
			PeerURLs: []string{"https://" + name + ":2380"}, ClientURLs: []string{endpoint}})
		fake.endpoints = append(fake.endpoints, endpoint)
		fake.members = append(fake.members, member)
	}
	return fake
}

// serve runs the member on the loopback over TLS, and returns its client URL.
func (m *fakeMember) serve(t *testing.T, serverTLS *tls.Config) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening: %v", err)
	}
	m.url = "https://" + listener.Addr().String()
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(serverTLS)))
	pb.RegisterClusterServer(server, m)
	pb.RegisterAuthServer(server, m)
	pb.RegisterMaintenanceServer(server, m)
	pb.RegisterKVServer(server, m)
	go func() { _ = server.Serve(&handshakesListener{Listener: listener, accepted: &m.accepted}) }() // Serve ends when the cleanup stops the server
	t.Cleanup(server.Stop)
	return m.url
}

// header is the response header of the member; the caller holds the cluster
// lock.
func (m *fakeMember) header() *pb.ResponseHeader {
	return &pb.ResponseHeader{MemberId: m.id, ClusterId: m.cluster.clusterID, Revision: m.cluster.revision}
}

// record keeps the call the member was asked, with those of the cluster.
func (m *fakeMember) record(name string) { m.cluster.record(name) }

// MemberList lists what the cluster holds, whichever member is asked.
func (m *fakeMember) MemberList(context.Context, *pb.MemberListRequest) (*pb.MemberListResponse, error) {
	m.record("MemberList")
	m.cluster.mu.Lock()
	defer m.cluster.mu.Unlock()
	return &pb.MemberListResponse{Header: m.header(), Members: slices.Clone(m.cluster.members)}, nil
}

// MemberAdd adds a member, a learner when asked to, with the next ID.
func (m *fakeMember) MemberAdd(_ context.Context, r *pb.MemberAddRequest) (*pb.MemberAddResponse, error) {
	m.record("MemberAdd " + map[bool]string{true: "learner", false: "voter"}[r.IsLearner] + " " + r.PeerURLs[0])
	m.cluster.mu.Lock()
	defer m.cluster.mu.Unlock()
	m.cluster.nextID++
	added := &pb.Member{ID: m.cluster.nextID, PeerURLs: slices.Clone(r.PeerURLs), IsLearner: r.IsLearner}
	m.cluster.members = append(m.cluster.members, added)
	return &pb.MemberAddResponse{Header: m.header(), Member: added}, nil
}

// MemberPromote promotes the learner, refusing while it is not in sync with
// the leader, as etcd does; the test says when it is.
func (m *fakeMember) MemberPromote(_ context.Context, r *pb.MemberPromoteRequest) (*pb.MemberPromoteResponse, error) {
	m.record("MemberPromote")
	m.cluster.mu.Lock()
	defer m.cluster.mu.Unlock()
	if !slices.ContainsFunc(m.cluster.members, func(member *pb.Member) bool { return member.ID == r.ID && member.IsLearner }) {
		return nil, rpctypes.ErrGRPCMemberNotLearner
	}
	if !m.cluster.inSync {
		return nil, rpctypes.ErrGRPCLearnerNotReady
	}
	for _, member := range m.cluster.members {
		if member.ID == r.ID {
			member.IsLearner = false
		}
	}
	return &pb.MemberPromoteResponse{Header: m.header()}, nil
}

// MemberRemove removes the member from the configuration, or says it is not
// there, as etcd does.
func (m *fakeMember) MemberRemove(_ context.Context, r *pb.MemberRemoveRequest) (*pb.MemberRemoveResponse, error) {
	m.record("MemberRemove")
	m.cluster.mu.Lock()
	defer m.cluster.mu.Unlock()
	for i, member := range m.cluster.members {
		if member.ID == r.ID {
			m.cluster.members = append(m.cluster.members[:i], m.cluster.members[i+1:]...)
			return &pb.MemberRemoveResponse{Header: m.header()}, nil
		}
	}
	return nil, rpctypes.ErrGRPCMemberNotFound
}

// AuthStatus says whether authentication is on.
func (m *fakeMember) AuthStatus(context.Context, *pb.AuthStatusRequest) (*pb.AuthStatusResponse, error) {
	m.record("AuthStatus")
	m.cluster.mu.Lock()
	defer m.cluster.mu.Unlock()
	return &pb.AuthStatusResponse{Header: m.header(), Enabled: m.cluster.authEnabled}, nil
}

// AuthEnable turns authentication on, as etcd does only with a root user
// holding the root role.
func (m *fakeMember) AuthEnable(context.Context, *pb.AuthEnableRequest) (*pb.AuthEnableResponse, error) {
	m.record("AuthEnable")
	m.cluster.mu.Lock()
	defer m.cluster.mu.Unlock()
	if !slices.Contains(m.cluster.users["root"], etcdRootRole) {
		return nil, rpctypes.ErrGRPCRootUserNotExist
	}
	m.cluster.authEnabled = true
	return &pb.AuthEnableResponse{Header: m.header()}, nil
}

// UserGet returns the user and its roles, or that there is none.
func (m *fakeMember) UserGet(_ context.Context, r *pb.AuthUserGetRequest) (*pb.AuthUserGetResponse, error) {
	m.record("UserGet " + r.Name)
	m.cluster.mu.Lock()
	defer m.cluster.mu.Unlock()
	roles, found := m.cluster.users[r.Name]
	if !found {
		return nil, rpctypes.ErrGRPCUserNotFound
	}
	return &pb.AuthUserGetResponse{Header: m.header(), Roles: slices.Clone(roles)}, nil
}

// UserAdd adds the user, with or without a password.
func (m *fakeMember) UserAdd(_ context.Context, r *pb.AuthUserAddRequest) (*pb.AuthUserAddResponse, error) {
	m.record("UserAdd " + r.Name + " noPassword=" + map[bool]string{true: "true", false: "false"}[r.GetOptions().GetNoPassword()])
	m.cluster.mu.Lock()
	defer m.cluster.mu.Unlock()
	if _, ok := m.cluster.users[r.Name]; ok {
		return nil, rpctypes.ErrGRPCUserAlreadyExist
	}
	m.cluster.users[r.Name] = nil
	return &pb.AuthUserAddResponse{Header: m.header()}, nil
}

// UserGrantRole grants the role.
func (m *fakeMember) UserGrantRole(_ context.Context, r *pb.AuthUserGrantRoleRequest) (*pb.AuthUserGrantRoleResponse, error) {
	m.record("UserGrantRole " + r.User + " " + r.Role)
	m.cluster.mu.Lock()
	defer m.cluster.mu.Unlock()
	m.cluster.users[r.User] = append(m.cluster.users[r.User], r.Role)
	return &pb.AuthUserGrantRoleResponse{Header: m.header()}, nil
}

// Status is what a member says of itself: its ID, the leader it follows,
// and what it reports about its Raft progress and database. A member that
// does not answer is unreachable.
func (m *fakeMember) Status(ctx context.Context, _ *pb.StatusRequest) (*pb.StatusResponse, error) {
	if m.statusBlocks {
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	if !m.answering {
		return nil, status.Error(codes.Unavailable, "etcdserver: server stopped")
	}
	m.record("Status")
	m.cluster.mu.Lock()
	defer m.cluster.mu.Unlock()
	return &pb.StatusResponse{
		Header:           m.header(),
		Version:          m.version,
		DbSize:           m.dbSize,
		Leader:           m.cluster.leaderID,
		RaftIndex:        m.raftIndex,
		RaftAppliedIndex: m.raftAppliedIndex,
		DbSizeInUse:      m.dbSizeInUse,
		DbSizeQuota:      m.dbSizeQuota,
	}, nil
}

// Range answers a range read with the current revision; the test asks for
// the revision through it.
func (m *fakeMember) Range(context.Context, *pb.RangeRequest) (*pb.RangeResponse, error) {
	m.record("Get")
	m.cluster.mu.Lock()
	defer m.cluster.mu.Unlock()
	return &pb.RangeResponse{Header: m.header()}, nil
}

// Compact compacts through the revision, saying it is compacted already when
// it is, as etcd does.
func (m *fakeMember) Compact(_ context.Context, r *pb.CompactionRequest) (*pb.CompactionResponse, error) {
	m.record("Compact " + strconv.FormatInt(r.Revision, 10))
	m.cluster.mu.Lock()
	defer m.cluster.mu.Unlock()
	if r.Revision <= m.cluster.compactedThrough {
		return nil, rpctypes.ErrGRPCCompacted
	}
	m.cluster.compactedThrough = r.Revision
	return &pb.CompactionResponse{Header: m.header()}, nil
}

// Alarm lists or deactivates the alarms of the cluster.
func (m *fakeMember) Alarm(_ context.Context, r *pb.AlarmRequest) (*pb.AlarmResponse, error) {
	switch r.Action {
	case pb.AlarmRequest_GET:
		m.record("Alarm GET")
		m.cluster.mu.Lock()
		defer m.cluster.mu.Unlock()
		return &pb.AlarmResponse{Header: m.header(), Alarms: slices.Clone(m.cluster.alarms)}, nil
	case pb.AlarmRequest_DEACTIVATE:
		m.record("Alarm DEACTIVATE " + r.Alarm.String())
		m.cluster.mu.Lock()
		defer m.cluster.mu.Unlock()
		kept := make([]*pb.AlarmMember, 0, len(m.cluster.alarms))
		var disarmed []*pb.AlarmMember
		for _, alarm := range m.cluster.alarms {
			matchAlarm := r.Alarm == pb.AlarmType_NONE || alarm.Alarm == r.Alarm
			matchMember := r.MemberID == 0 || alarm.MemberID == r.MemberID
			if matchAlarm && matchMember {
				disarmed = append(disarmed, alarm)
				continue
			}
			kept = append(kept, alarm)
		}
		m.cluster.alarms = kept
		return &pb.AlarmResponse{Header: m.header(), Alarms: disarmed}, nil
	default:
		return nil, status.Error(codes.InvalidArgument, "unsupported alarm action")
	}
}

// Defragment records which member was defragmented.
func (m *fakeMember) Defragment(context.Context, *pb.DefragmentRequest) (*pb.DefragmentResponse, error) {
	m.record("Defragment " + m.url)
	m.cluster.mu.Lock()
	defer m.cluster.mu.Unlock()
	return &pb.DefragmentResponse{Header: m.header()}, nil
}

// MoveLeader transfers leadership when the member is the leader, as etcd
// does.
func (m *fakeMember) MoveLeader(_ context.Context, r *pb.MoveLeaderRequest) (*pb.MoveLeaderResponse, error) {
	m.record("MoveLeader " + strconv.FormatUint(r.TargetID, 10))
	m.cluster.mu.Lock()
	defer m.cluster.mu.Unlock()
	if m.cluster.leaderID != m.id {
		return nil, status.Error(codes.FailedPrecondition, "etcdserver: not leader")
	}
	m.cluster.leaderID = r.TargetID
	return &pb.MoveLeaderResponse{Header: m.header()}, nil
}

// tlsMaterial is a CA and a certificate of it, valid for a server on the
// loopback and for a client alike, as PEM and as a TLS configuration.
type tlsMaterial struct {
	caPEM, certPEM, keyPEM []byte
	serverTLS              *tls.Config
}

// newTLSMaterial makes the material of a throwaway CA.
func newTLSMaterial(t *testing.T) tlsMaterial {
	t.Helper()
	now := time.Now()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ca := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "etcd-test-ca"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, ca, ca, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCertificate, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	certificate := &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "127.0.0.1"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		DNSNames: []string{"localhost"}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, certificate, ca, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	pemBlock := func(blockType string, bytes []byte) []byte {
		return pem.EncodeToMemory(&pem.Block{Type: blockType, Bytes: bytes})
	}
	pair, err := tls.X509KeyPair(pemBlock("CERTIFICATE", der), pemBlock("EC PRIVATE KEY", keyDER))
	if err != nil {
		t.Fatal(err)
	}
	clients := x509.NewCertPool()
	clients.AddCert(caCertificate)
	return tlsMaterial{
		caPEM:   pemBlock("CERTIFICATE", caDER),
		certPEM: pemBlock("CERTIFICATE", der),
		keyPEM:  pemBlock("EC PRIVATE KEY", keyDER),
		serverTLS: &tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{pair},
			ClientAuth:   tls.RequireAndVerifyClientCert,
			ClientCAs:    clients,
		},
	}
}

// identityOf returns the identity of the fake's material.
func (f *fakeEtcd) identity() Identity {
	return Identity{CA: f.material.caPEM, Certificate: f.material.certPEM, Key: f.material.keyPEM}
}

// A member that does not answer its Status (a restarting member) only marks
// itself not ready and only costs the probe its own timeout: the member
// asked beside it gets its status, and the probe ends at that timeout.
func TestOneSlowMemberStatusDoesNotStarveTheOthers(t *testing.T) {
	fake := startFakeEtcd(t)
	fake.members[1].answering = true
	fake.members[1].statusBlocks = true
	pool := NewClientPool(Dialer(zap.NewNop()), time.Hour, 0)
	stop := startPool(t, pool)
	ctx := protocolContext(t)
	listed := listThroughPool(t, ctx, pool, fake)

	started := time.Now()
	probed, alarms := probeMembers(ctx, pool.Dial, fake.identity(), listed)
	elapsed := time.Since(started)
	if elapsed > memberStatusTimeout+2*time.Second {
		t.Errorf("the probe took %s: a stalled member spent the budget of the other (limit %s)", elapsed, memberStatusTimeout)
	}
	if len(probed) != 2 {
		t.Fatalf("expected 2 members, got %d", len(probed))
	}
	if !probed[0].Ready || probed[0].RaftIndex != 12 {
		t.Errorf("the answering member alpha should be Ready with its status while beta stalls, got %+v", probed[0])
	}
	if probed[1].Ready {
		t.Error("the stalled member beta should not be Ready")
	}
	if len(alarms) != 0 {
		t.Errorf("a cluster with no alarm should probe none, got %v", alarms)
	}
	stop()
}

// listThroughPool lists the members of the fake through the pool, the way
// the pass of a cluster does, and releases the client.
func listThroughPool(t *testing.T, ctx context.Context, pool *ClientPool, fake *fakeEtcd) []Member {
	t.Helper()
	protocol := dialPool(t, pool, fake.endpoints, fake.identity())
	members, clusterID, err := protocol.Members(ctx)
	releasePool(t, protocol)
	if err != nil || clusterID != 42 {
		t.Fatalf("listing the members through the pooled client: cluster %d, %v", clusterID, err)
	}
	return members
}

// dialFake dials the fake etcd with the fake's identity and closes the
// protocol when the test ends.
func dialFake(t *testing.T, fake *fakeEtcd, endpoints []string) Protocol {
	t.Helper()
	protocol, err := Dialer(zap.NewNop())(context.Background(), endpoints, fake.identity())
	if err != nil {
		t.Fatalf("dialing the fake etcd: %v", err)
	}
	t.Cleanup(func() {
		if err := protocol.Close(); err != nil {
			t.Errorf("closing the client: %v", err)
		}
	})
	return protocol
}

// A member is probed over one connection: the one dialed to its client URL
// carries its Status and then its Alarms, and through the pool the probe of
// the pass after it takes the same one. Over two passes a member accepts two
// connections, the one the client of the cluster opened and the one of its
// probe, where clientv3's own Status opened one per call. A pass of a
// two-member cluster asks 2 + 2m RPCs: MemberList and AuthStatus on the
// client of the cluster, Status and AlarmList on each member's own.
func TestAProbeRidesTheConnectionItDialed(t *testing.T) {
	fake := startFakeEtcd(t)
	fake.members[1].answering = true
	fake.cluster.mu.Lock()
	fake.cluster.alarms = []*pb.AlarmMember{{MemberID: 1, Alarm: pb.AlarmType_NOSPACE}}
	fake.cluster.mu.Unlock()
	pool := NewClientPool(Dialer(zap.NewNop()), time.Hour, 0)
	stop := startPool(t, pool)
	ctx := protocolContext(t)
	before := readPoolMetrics(t)

	for pass := range 2 {
		mark := len(fake.cluster.asked(0))
		listed := listThroughPool(t, ctx, pool, fake)
		protocol := dialPool(t, pool, fake.endpoints, fake.identity())
		if _, err := protocol.AuthEnabled(ctx); err != nil {
			t.Fatalf("pass %d: asking whether authentication is on: %v", pass+1, err)
		}
		releasePool(t, protocol)
		probed, alarms := probeMembers(ctx, pool.Dial, fake.identity(), listed)
		if asked := fake.cluster.asked(mark); !slices.Equal(slices.Sorted(slices.Values(asked)),
			[]string{"Alarm GET", "Alarm GET", "AuthStatus", "MemberList", "Status", "Status"}) {
			t.Errorf("pass %d: a pass should ask MemberList, AuthStatus and per member Status and AlarmList, etcd was asked %v", pass+1, asked)
		}
		if len(probed) != 2 || !probed[0].Ready || !probed[0].Leader || !probed[1].Ready || probed[1].Leader {
			t.Fatalf("pass %d: both members answer, alpha alone leads: %+v", pass+1, probed)
		}
		if alpha := probed[0]; alpha.RaftIndex != 12 || alpha.RaftAppliedIndex != 11 || alpha.DbSize != 4096 ||
			alpha.DbSizeInUse != 2048 || alpha.DbSizeQuota != 1<<30 || alpha.Version != "3.7.0" {
			t.Errorf("pass %d: alpha should report its Raft progress, database and version, got %+v", pass+1, alpha)
		}
		// Every member reports the alarm of the cluster: it comes once.
		if diff := cmp.Diff([]Alarm{{Type: "NOSPACE", MemberID: 1}}, alarms); diff != "" {
			t.Errorf("pass %d: the alarms, diff (-want +got):\n%s", pass+1, diff)
		}
	}
	for _, member := range fake.members {
		if got := member.handshakes(); got != 2 {
			t.Errorf("%s accepted %d connections over two passes, want the client of the cluster and the probe of the member", member.url, got)
		}
	}
	if misses := readPoolMetrics(t).misses - before.misses; misses != 3 {
		t.Errorf("two passes made %d dials, want three: the client of the cluster and one per member, both passes leasing them", int64(misses))
	}
	stop()
}

// A settled pass costs no handshake: the connections a client opened for its
// first member list carry the lists of every pass after it, through the pool.
// Members asks nothing of the members themselves: a Status asked through
// clientv3's own Status opened a connection of its own, one per member and
// per pass.
func TestMembersListsWithoutAHandshakePerPass(t *testing.T) {
	fake := startFakeEtcd(t)
	fake.members[1].answering = true
	pool := NewClientPool(Dialer(zap.NewNop()), time.Hour, 0)
	stop := startPool(t, pool)
	ctx := protocolContext(t)

	for pass := range 2 {
		protocol := dialPool(t, pool, fake.endpoints, fake.identity())
		mark := len(fake.cluster.asked(0))
		members, _, err := protocol.Members(ctx)
		if err != nil || len(members) != 2 {
			t.Fatalf("pass %d: listing the members through the pooled client: %d members, %v", pass+1, len(members), err)
		}
		releasePool(t, protocol)
		if asked := fake.cluster.asked(mark); !slices.Equal(asked, []string{"MemberList"}) {
			t.Errorf("pass %d: listing the members should only list, etcd was asked %v", pass+1, asked)
		}
	}
	for _, member := range fake.members {
		if got := member.handshakes(); got != 1 {
			t.Errorf("%s accepted %d connections over two passes, want the one its client opened", member.url, got)
		}
	}
	stop()
}

// protocolContext returns a context bounded by protocolTimeout.
func protocolContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), protocolTimeout)
	t.Cleanup(cancel)
	return ctx
}

// The client speaks the protocol of etcd: it lists the members with their
// cluster ID and status, adds learners and promotes them reading etcd's
// refusal, removes them idempotently, and makes a user root without a
// password before it turns authentication on.
func TestProtocolSpeaksEtcd(t *testing.T) {
	fake := startFakeEtcd(t)
	protocol := dialFake(t, fake, fake.endpoints)
	ctx := protocolContext(t)

	members, clusterID, err := protocol.Members(ctx)
	if err != nil {
		t.Fatalf("listing the members: %v", err)
	}
	if clusterID != 42 {
		t.Errorf("the cluster ID should be 42, got %d", clusterID)
	}
	if len(members) != 2 {
		t.Fatalf("the members should be two, got %+v", members)
	}
	alpha, beta := members[0], members[1]
	if alpha.ID != 1 || alpha.Name != "alpha" || alpha.PeerURL != "https://alpha:2380" ||
		alpha.ClientURL != fake.endpoints[0] || alpha.Learner || alpha.Ready || alpha.Leader {
		t.Errorf("the first member should be listed, and asked nothing yet, got %+v", alpha)
	}
	if beta.ID != 2 || beta.Name != "beta" || beta.Ready || beta.Leader || beta.Learner {
		t.Errorf("the second member answers nothing, got %+v", beta)
	}

	// The status of a member is asked on the connection dialed to it alone:
	// alpha leads and reports its Raft progress, its database and its
	// version; beta, listed but stopped, answers nothing.
	status, err := dialFake(t, fake, fake.endpoints[:1]).Status(ctx)
	if err != nil || !status.Leader || status.RaftIndex != 12 || status.RaftAppliedIndex != 11 ||
		status.DbSize != 4096 || status.DbSizeInUse != 2048 || status.DbSizeQuota != 1<<30 || status.Version != "3.7.0" {
		t.Errorf("alpha should answer its status with its Raft progress, database and version, got %+v and %v", status, err)
	}
	// A member that answers nothing keeps being asked until its context
	// ends: the probe gives it memberStatusTimeout.
	stoppedCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	if _, err := dialFake(t, fake, fake.endpoints[1:]).Status(stoppedCtx); err == nil {
		t.Error("the status of a member that answers nothing should fail")
	}

	// A learner is added as one, and gets the ID etcd gave it.
	mark := len(fake.cluster.asked(0))
	id, err := protocol.AddLearner(ctx, "https://gamma:2380")
	if err != nil || id != 3 {
		t.Fatalf("adding a learner: %d and %v, want 3", id, err)
	}
	if diff := cmp.Diff([]string{"MemberAdd learner https://gamma:2380"}, fake.cluster.asked(mark)); diff != "" {
		t.Errorf("the calls of etcd, diff (-want +got):\n%s", diff)
	}

	// The learner is listed before it started, without a client URL: nothing
	// is asked of it.
	members, _, err = protocol.Members(ctx)
	if err != nil {
		t.Fatalf("listing the members with the learner: %v", err)
	}
	if len(members) != 3 || members[2].ID != 3 || !members[2].Learner || members[2].Ready || members[2].ClientURL != "" || members[2].PeerURL != "https://gamma:2380" {
		t.Errorf("the added member should be listed as a learner without a client URL, got %+v", members)
	}

	mark = len(fake.cluster.asked(0))
	if err := protocol.Promote(ctx, id); !errors.Is(err, ErrLearnerNotReady) {
		t.Errorf("promoting a learner not in sync should say so, got %v", err)
	}
	fake.cluster.mu.Lock()
	fake.cluster.inSync = true
	fake.cluster.mu.Unlock()
	if err := protocol.Promote(ctx, id); err != nil {
		t.Errorf("promoting a learner in sync: %v", err)
	}
	if err := protocol.Promote(ctx, id); err != nil {
		t.Errorf("promoting a member that is a voter already is done: %v", err)
	}
	if diff := cmp.Diff([]string{"MemberPromote", "MemberPromote", "MemberPromote"}, fake.cluster.asked(mark)); diff != "" {
		t.Errorf("the calls of etcd, diff (-want +got):\n%s", diff)
	}

	// A member leaves the configuration; one etcd does not know is out already.
	mark = len(fake.cluster.asked(0))
	if err := protocol.Remove(ctx, id); err != nil {
		t.Errorf("removing the member: %v", err)
	}
	if err := protocol.Remove(ctx, id); err != nil {
		t.Errorf("removing a member that is gone already is done: %v", err)
	}
	if diff := cmp.Diff([]string{"MemberRemove", "MemberRemove"}, fake.cluster.asked(mark)); diff != "" {
		t.Errorf("the calls of etcd, diff (-want +got):\n%s", diff)
	}

	// Authentication goes on with the users in place: each is looked up,
	// added without a password and granted the root role, once.
	if enabled, err := protocol.AuthEnabled(ctx); err != nil || enabled {
		t.Fatalf("authentication should be off, got %v and %v", enabled, err)
	}
	mark = len(fake.cluster.asked(0))
	for _, user := range []string{"root", etcdv1alpha1.EtcdAdminUser} {
		if err := protocol.EnsureRootUser(ctx, user); err != nil {
			t.Fatalf("making sure of the user %s: %v", user, err)
		}
	}
	if err := protocol.EnsureRootUser(ctx, etcdv1alpha1.EtcdAdminUser); err != nil {
		t.Fatalf("making sure of a user that is there: %v", err)
	}
	if err := protocol.EnableAuth(ctx); err != nil {
		t.Fatalf("turning authentication on: %v", err)
	}
	if enabled, err := protocol.AuthEnabled(ctx); err != nil || !enabled {
		t.Errorf("authentication should be on, got %v and %v", enabled, err)
	}
	if diff := cmp.Diff([]string{
		"UserGet root", "UserAdd root noPassword=true", "UserGrantRole root root",
		"UserGet etcd-admin", "UserAdd etcd-admin noPassword=true", "UserGrantRole etcd-admin root",
		"UserGet etcd-admin", "AuthEnable", "AuthStatus",
	}, fake.cluster.asked(mark)); diff != "" {
		t.Errorf("the calls of etcd, diff (-want +got):\n%s", diff)
	}
}

// A trust bundle that is no certificate, a certificate that does not match
// its key, and an identity the server does not trust are refused before or
// during the first call, with nothing else as authority.
func TestDialRefusesWrongOrMissingIdentity(t *testing.T) {
	fake := startFakeEtcd(t)
	other := newTLSMaterial(t)
	dial := Dialer(zap.NewNop())
	for _, tc := range []struct {
		name     string
		identity Identity
	}{
		{"a missing identity", Identity{}},
		{"a trust bundle that is no certificate", Identity{CA: []byte("the-ca"), Certificate: []byte("x"), Key: []byte("y")}},
		{"a certificate with no key", Identity{CA: fake.material.caPEM, Certificate: fake.material.certPEM}},
		{"a certificate with another key", Identity{CA: fake.material.caPEM, Certificate: other.certPEM, Key: fake.material.keyPEM}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := dial(context.Background(), fake.endpoints, tc.identity); err == nil {
				t.Error("the identity should be refused")
			}
		})
	}
	for _, tc := range []struct {
		name     string
		identity Identity
	}{
		{"a trust bundle without the server's CA", Identity{CA: other.caPEM, Certificate: fake.material.certPEM, Key: fake.material.keyPEM}},
		{"a client certificate the server does not trust", Identity{CA: fake.material.caPEM, Certificate: other.certPEM, Key: other.keyPEM}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			protocol, err := dial(context.Background(), fake.endpoints, tc.identity)
			if err != nil {
				t.Fatalf("dialing should be lazy until the first call: %v", err)
			}
			t.Cleanup(func() {
				if err := protocol.Close(); err != nil {
					t.Errorf("closing the client: %v", err)
				}
			})
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if _, _, err := protocol.Members(ctx); err == nil {
				t.Error("the first call should fail the TLS handshake")
			}
		})
	}
}

// The client lists the alarms with their type names and member IDs, disarms
// the named type, and refuses an unknown name without calling etcd.
func TestAlarms(t *testing.T) {
	fake := startFakeEtcd(t)
	fake.cluster.mu.Lock()
	fake.cluster.alarms = []*pb.AlarmMember{
		{MemberID: 1, Alarm: pb.AlarmType_NOSPACE},
		{MemberID: 2, Alarm: pb.AlarmType_CORRUPT},
	}
	fake.cluster.mu.Unlock()
	protocol := dialFake(t, fake, fake.endpoints)
	ctx := protocolContext(t)

	alarms, err := protocol.Alarms(ctx)
	if err != nil {
		t.Fatalf("listing the alarms: %v", err)
	}
	want := []Alarm{{Type: "NOSPACE", MemberID: 1}, {Type: "CORRUPT", MemberID: 2}}
	if diff := cmp.Diff(want, alarms); diff != "" {
		t.Errorf("the alarms, diff (-want +got):\n%s", diff)
	}
	mark := len(fake.cluster.asked(0))
	if err := protocol.Disarm(ctx, "NOSPACE"); err != nil {
		t.Fatalf("disarming NOSPACE: %v", err)
	}
	if diff := cmp.Diff([]string{"Alarm DEACTIVATE NOSPACE"}, fake.cluster.asked(mark)); diff != "" {
		t.Errorf("the calls of etcd, diff (-want +got):\n%s", diff)
	}
	alarms, err = protocol.Alarms(ctx)
	if err != nil {
		t.Fatalf("listing the alarms after disarming: %v", err)
	}
	if diff := cmp.Diff([]Alarm{{Type: "CORRUPT", MemberID: 2}}, alarms); diff != "" {
		t.Errorf("the remaining alarms, diff (-want +got):\n%s", diff)
	}
	mark = len(fake.cluster.asked(0))
	if err := protocol.Disarm(ctx, "BOGUS"); err == nil {
		t.Error("disarming an unknown alarm should fail")
	}
	if diff := cmp.Diff([]string{}, fake.cluster.asked(mark)); diff != "" {
		t.Errorf("an unknown alarm should not reach etcd, diff (-want +got):\n%s", diff)
	}
}

// The maintenance operations: revision from a linearizable read, compaction
// that tolerates an already compacted revision, defragmentation on the first
// dialed endpoint, and moving leadership from the leader endpoint.
func TestMaintenance(t *testing.T) {
	fake := startFakeEtcd(t)
	fake.cluster.mu.Lock()
	fake.cluster.revision = 77
	fake.cluster.mu.Unlock()
	protocol := dialFake(t, fake, fake.endpoints)
	ctx := protocolContext(t)

	rev, err := protocol.Revision(ctx)
	if err != nil || rev != 77 {
		t.Fatalf("revision: %d and %v, want 77", rev, err)
	}
	if got := fake.cluster.asked(0); !slices.Equal(got[len(got)-1:], []string{"Get"}) {
		t.Errorf("the revision should come from a read, got %v", got)
	}

	mark := len(fake.cluster.asked(0))
	if err := protocol.Compact(ctx, 10); err != nil {
		t.Fatalf("compacting 10: %v", err)
	}
	if err := protocol.Compact(ctx, 10); err != nil {
		t.Fatalf("compacting an already compacted revision is no failure: %v", err)
	}
	if diff := cmp.Diff([]string{"Compact 10", "Compact 10"}, fake.cluster.asked(mark)); diff != "" {
		t.Errorf("the calls of etcd, diff (-want +got):\n%s", diff)
	}

	mark = len(fake.cluster.asked(0))
	if err := protocol.Defragment(ctx); err != nil {
		t.Fatalf("defragmenting: %v", err)
	}
	if diff := cmp.Diff([]string{"Defragment " + fake.endpoints[0]}, fake.cluster.asked(mark)); diff != "" {
		t.Errorf("defragmenting should use the first dialed endpoint, diff (-want +got):\n%s", diff)
	}

	// The leader moves leadership when asked on its own endpoint.
	leader := dialFake(t, fake, fake.endpoints[:1])
	mark = len(fake.cluster.asked(0))
	if err := leader.MoveLeader(ctx, 2); err != nil {
		t.Fatalf("moving the leader: %v", err)
	}
	if diff := cmp.Diff([]string{"MoveLeader 2"}, fake.cluster.asked(mark)); diff != "" {
		t.Errorf("the calls of etcd, diff (-want +got):\n%s", diff)
	}
	fake.cluster.mu.Lock()
	gotLeader := fake.cluster.leaderID
	fake.cluster.mu.Unlock()
	if gotLeader != 2 {
		t.Errorf("leadership should have moved to member 2, got %d", gotLeader)
	}
}
