package snapshot

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io/fs"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

// The tests in this file drive the snapshot-save agent against a fake etcd
// member: a gRPC server speaking the protocol of etcd on the loopback, over
// TLS. They prove that what the member streams ends up in the target and in
// the termination message; what etcd makes of a real snapshot is for kind.

// fakeMember is one etcd member: it answers Status with its revision and
// streams the snapshot it holds.
type fakeMember struct {
	pb.UnimplementedMaintenanceServer
	revision int64
	chunks   [][]byte
	// gate, when set, is what the member waits for after its first chunk: a
	// client that held the whole snapshot before writing any of it would
	// never open it.
	gate <-chan struct{}
	// statusError, when set, is what Status answers instead.
	statusError error
}

// Status is what the member says of itself.
func (m *fakeMember) Status(context.Context, *pb.StatusRequest) (*pb.StatusResponse, error) {
	if m.statusError != nil {
		return nil, m.statusError
	}
	return &pb.StatusResponse{
		Header:  &pb.ResponseHeader{ClusterId: 42, MemberId: 1, Revision: m.revision},
		Version: "3.7.0",
	}, nil
}

// Snapshot streams the chunks, the first one carrying the header. etcd ends
// its own stream with the digest of the snapshot, which the client library
// hands out like any other byte: the agent writes what it is given.
func (m *fakeMember) Snapshot(_ *pb.SnapshotRequest, stream grpc.ServerStreamingServer[pb.SnapshotResponse]) error {
	for i, chunk := range m.chunks {
		response := &pb.SnapshotResponse{Blob: chunk}
		if i == 0 {
			response.Header = &pb.ResponseHeader{ClusterId: 42, MemberId: 1, Revision: m.revision}
		}
		if err := stream.Send(response); err != nil {
			return err
		}
		if i == 0 && m.gate != nil {
			select {
			case <-m.gate:
			case <-stream.Context().Done():
				return stream.Context().Err()
			}
		}
	}
	return nil
}

// serve runs the member on the loopback over TLS and returns its client URL.
func (m *fakeMember) serve(t *testing.T, serverTLS *tls.Config) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening: %v", err)
	}
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(serverTLS)))
	pb.RegisterMaintenanceServer(server, m)
	go func() { _ = server.Serve(listener) }() // Serve ends when the cleanup stops the server
	t.Cleanup(server.Stop)
	return "https://" + listener.Addr().String()
}

// memberMaterial is a CA and a certificate of it, valid for a server on the
// loopback and for a client alike, as PEM and as a TLS configuration.
type memberMaterial struct {
	caPEM, certPEM, keyPEM []byte
	serverTLS              *tls.Config
}

// newMemberMaterial makes the material of a throwaway CA.
func newMemberMaterial(t *testing.T) memberMaterial {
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
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "etcd-admin"},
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
	return memberMaterial{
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

// write puts the material into dir as the files the agent reads.
func (m memberMaterial) write(t *testing.T, dir string) {
	t.Helper()
	writeTestFile(t, filepath.Join(dir, "ca.crt"), string(m.caPEM), 0o600)
	writeTestFile(t, filepath.Join(dir, "tls.crt"), string(m.certPEM), 0o600)
	writeTestFile(t, filepath.Join(dir, "tls.key"), string(m.keyPEM), 0o600)
}

// saveArgs are the flags of a run against the member whose material is in
// dir, writing its termination message there.
func saveArgs(dir, endpoint string) []string {
	return []string{
		"--endpoint", endpoint,
		"--ca-cert", filepath.Join(dir, "ca.crt"),
		"--client-cert", filepath.Join(dir, "tls.crt"),
		"--client-key", filepath.Join(dir, "tls.key"),
		"--termination-message", filepath.Join(dir, "termination-log"),
		"--timeout", "30s",
	}
}

// readTermination reads what the agent wrote for Kubernetes.
func readTermination(t *testing.T, path string) (sizeBytes, revision int64) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading the termination message: %v", err)
	}
	if len(raw) > 4<<10 {
		t.Errorf("termination message is %d bytes, want at most 4096", len(raw))
	}
	var message struct {
		SizeBytes int64 `json:"sizeBytes"`
		Revision  int64 `json:"revision"`
	}
	if err := json.Unmarshal(raw, &message); err != nil {
		t.Fatalf("termination message %q: %v", raw, err)
	}
	return message.SizeBytes, message.Revision
}

// assertOnlyFiles proves dir holds nothing but the member material and the
// files the test expects the agent to write.
func assertOnlyFiles(t *testing.T, dir string, written ...string) {
	t.Helper()
	expected := map[string]bool{"ca.crt": true, "tls.crt": true, "tls.key": true}
	for _, name := range written {
		expected[name] = true
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("reading %s: %v", dir, err)
	}
	for _, entry := range entries {
		if !expected[entry.Name()] {
			t.Errorf("%s should not be in %s", entry.Name(), dir)
		}
	}
}

// A snapshot that stops half way leaves neither the file nor a temporary
// file behind.
func TestWriteSnapshotFileKeepsNothingOfAFailedSnapshot(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "snapshot.db")
	size, err := writeSnapshotFile(path, &failingReader{head: []byte("partial")})
	if err == nil {
		t.Fatal("a snapshot whose transfer failed must be an error")
	}
	if size != 0 {
		t.Errorf("a failed snapshot has no size, got %d", size)
	}
	if !strings.Contains(err.Error(), "write snapshot file") {
		t.Errorf("the error should name the failed write, got %v", err)
	}
	if strings.Contains(err.Error(), "close snapshot file") {
		t.Errorf("the copy failed, not the close: %v", err)
	}
	if _, statErr := os.Stat(path); !errors.Is(statErr, fs.ErrNotExist) {
		t.Errorf("the path should hold nothing, got %v", statErr)
	}
	entries, readErr := os.ReadDir(dir)
	if readErr != nil {
		t.Fatalf("reading the directory: %v", readErr)
	}
	if len(entries) != 0 {
		t.Errorf("no temporary file should be left behind, got %v", entries)
	}
}

// A transfer that fails half way is reported as a failed write of no size.
func TestFillAndCloseReportsTheFailedWrite(t *testing.T) {
	dir := t.TempDir()
	file, err := os.CreateTemp(dir, "snapshot-*")
	if err != nil {
		t.Fatalf("creating the file: %v", err)
	}
	size, err := fillAndClose(file, file.Name(), &failingReader{head: []byte("partial")})
	if err == nil {
		t.Fatal("a transfer that failed must be an error")
	}
	if size != 0 {
		t.Errorf("a failed transfer has no size, got %d", size)
	}
	if !strings.Contains(err.Error(), "write snapshot file") {
		t.Errorf("the error should name the failed write, got %v", err)
	}
	if strings.Contains(err.Error(), "close snapshot file") {
		t.Errorf("the copy failed, not the close: %v", err)
	}
}

func TestSnapshotSaveWritesFileAndTerminationMessage(t *testing.T) {
	material := newMemberMaterial(t)
	dir := t.TempDir()
	material.write(t, dir)
	member := &fakeMember{revision: 4242, chunks: [][]byte{[]byte("chunk-one"), []byte("chunk-two")}}
	endpoint := member.serve(t, material.serverTLS)
	output := filepath.Join(dir, "snapshot.db")

	var stdout, stderr bytes.Buffer
	if err := SaveCLI(append(saveArgs(dir, endpoint), "--output", output), &stdout, &stderr); err != nil {
		t.Fatalf("SaveCLI: %v (stderr %s)", err, stderr.String())
	}
	data, err := os.ReadFile(output)
	if err != nil {
		t.Fatalf("reading the snapshot: %v", err)
	}
	if string(data) != "chunk-onechunk-two" {
		t.Errorf("snapshot = %q, want the bytes the member streamed", data)
	}
	sizeBytes, revision := readTermination(t, filepath.Join(dir, "termination-log"))
	if sizeBytes != int64(len(data)) || revision != 4242 {
		t.Errorf("termination message = size %d revision %d, want size %d revision 4242", sizeBytes, revision, len(data))
	}
	if !strings.Contains(stdout.String(), "snapshot save complete") {
		t.Errorf("stdout = %q, want the completion log", stdout.String())
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("reading %s: %v", dir, err)
	}
	if len(entries) != 5 {
		names := make([]string, len(entries))
		for i, entry := range entries {
			names[i] = entry.Name()
		}
		t.Errorf("%s holds %q, want the material, the snapshot and the termination message", dir, names)
	}
}

func TestSnapshotSaveStreamsToS3(t *testing.T) {
	const part = 64 << 10
	first := bytes.Repeat([]byte("a"), part)
	second := bytes.Repeat([]byte("b"), part)
	s3 := startGatedS3(t, part)

	material := newMemberMaterial(t)
	dir := t.TempDir()
	material.write(t, dir)
	member := &fakeMember{revision: 7, chunks: [][]byte{first, second}, gate: s3.opened}
	endpoint := member.serve(t, material.serverTLS)
	credentials := t.TempDir()
	writeTestFile(t, filepath.Join(credentials, "accessKeyID"), "AKIDEXAMPLE\n", 0o600)
	writeTestFile(t, filepath.Join(credentials, "secretAccessKey"), "SECRETEXAMPLE\n", 0o600)

	args := append(saveArgs(dir, endpoint),
		"--bucket", "backups",
		"--key", "dir/snap",
		"--s3-endpoint", s3.url,
		"--region", "us-west-2",
		"--credentials-dir", credentials,
		"--timeout", "15s",
	)
	var stdout, stderr bytes.Buffer
	if err := SaveCLI(args, &stdout, &stderr); err != nil {
		t.Fatalf("SaveCLI: %v (stderr %s)", err, stderr.String())
	}
	req := <-s3.captured
	if req.method != http.MethodPut {
		t.Errorf("method = %q, want PUT", req.method)
	}
	if req.path != "/backups/dir/snap" {
		t.Errorf("path = %q", req.path)
	}
	if want := append(bytes.Clone(first), second...); !bytes.Equal(req.body, want) {
		t.Errorf("uploaded %d bytes, want the %d bytes the member streamed", len(req.body), len(want))
	}
	checkSignature(t, req, "AKIDEXAMPLE", "us-west-2", "SECRETEXAMPLE", unsignedPayloadHash)
	sizeBytes, revision := readTermination(t, filepath.Join(dir, "termination-log"))
	if sizeBytes != 2*part || revision != 7 {
		t.Errorf("termination message = size %d revision %d, want size %d revision 7", sizeBytes, revision, 2*part)
	}
	assertOnlyFiles(t, dir, "termination-log")
}

func TestSnapshotSaveFailsWhenEndpointUnreachable(t *testing.T) {
	material := newMemberMaterial(t)
	dir := t.TempDir()
	material.write(t, dir)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening: %v", err)
	}
	endpoint := "https://" + listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("closing the listener: %v", err)
	}

	args := append(saveArgs(dir, endpoint), "--output", filepath.Join(dir, "snapshot.db"), "--timeout", "2s")
	var stdout, stderr bytes.Buffer
	err = SaveCLI(args, &stdout, &stderr)
	if err == nil {
		t.Fatal("SaveCLI should fail when the endpoint is unreachable")
	}
	if !strings.Contains(err.Error(), endpoint) {
		t.Errorf("error should name the endpoint, got %v", err)
	}
	assertOnlyFiles(t, dir)
}

func TestSnapshotSaveFailsWhenAuthenticationFails(t *testing.T) {
	material := newMemberMaterial(t)
	dir := t.TempDir()
	material.write(t, dir)
	member := &fakeMember{
		revision:    1,
		chunks:      [][]byte{[]byte("snapshot")},
		statusError: rpctypes.ErrGRPCPermissionDenied,
	}
	endpoint := member.serve(t, material.serverTLS)

	args := append(saveArgs(dir, endpoint), "--output", filepath.Join(dir, "snapshot.db"))
	var stdout, stderr bytes.Buffer
	err := SaveCLI(args, &stdout, &stderr)
	if err == nil {
		t.Fatal("SaveCLI should fail when etcd refuses the credential")
	}
	if !strings.Contains(err.Error(), "permission denied") {
		t.Errorf("error should say why etcd refused, got %v", err)
	}
	assertOnlyFiles(t, dir)
}

func TestSnapshotSaveRequiresOneTarget(t *testing.T) {
	dir := t.TempDir()
	for name, args := range map[string][]string{
		"no target": saveArgs(dir, "https://127.0.0.1:2379"),
		"two targets": append(saveArgs(dir, "https://127.0.0.1:2379"),
			"--output", filepath.Join(dir, "snapshot.db"),
			"--bucket", "backups",
			"--key", "db",
		),
	} {
		t.Run(name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			err := SaveCLI(args, &stdout, &stderr)
			if err == nil {
				t.Fatal("SaveCLI should refuse the target")
			}
			if !strings.Contains(err.Error(), "target") {
				t.Errorf("error should name the target, got %v", err)
			}
		})
	}
}
