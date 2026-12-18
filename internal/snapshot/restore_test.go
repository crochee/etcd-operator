package snapshot

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
)

func snapshotServer(t *testing.T, data []byte) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		writeBody(w, data)
	}))
	t.Cleanup(srv.Close)
	return srv, &hits
}

func baseRestoreConfig(dataDir, snapshotDir, endpoint string) RestoreConfig {
	return RestoreConfig{
		DataDir:             dataDir,
		SnapshotDir:         snapshotDir,
		Name:                "cluster-0",
		PeerURL:             "http://cluster-0:2380",
		InitialCluster:      "cluster-0=http://cluster-0:2380",
		InitialClusterToken: "token-1",
		S3: S3Config{
			Bucket:          "bucket",
			Key:             "dir/snap",
			Endpoint:        endpoint,
			Region:          "us-east-1",
			AccessKeyID:     "AKID",
			SecretAccessKey: "SECRET",
		},
	}
}

func writeTestFile(t *testing.T, path, content string, mode fs.FileMode) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), mode); err != nil {
		t.Fatalf("writing %s: %v", path, err)
	}
}

func TestRestoreSkipsWhenMemberExists(t *testing.T) {
	dataDir := t.TempDir()
	memberDir := filepath.Join(dataDir, "member")
	if err := os.MkdirAll(memberDir, 0o755); err != nil {
		t.Fatalf("creating member dir: %v", err)
	}
	writeTestFile(t, filepath.Join(dataDir, "keep"), "keep-me", 0o600)
	writeTestFile(t, filepath.Join(memberDir, "wal"), "member-data", 0o600)
	snapshotDir := t.TempDir()
	srv, hits := snapshotServer(t, []byte("snapshot"))
	cfg := baseRestoreConfig(dataDir, snapshotDir, srv.URL)
	cfg.Run = func(context.Context, string, ...string) error {
		t.Error("etcdutl must not run when the member dir exists")
		return errors.New("unexpected etcdutl")
	}

	if err := Restore(context.Background(), cfg); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	if hits.Load() != 0 {
		t.Errorf("snapshot was downloaded %d times, want 0", hits.Load())
	}
	data, err := os.ReadFile(filepath.Join(dataDir, "keep"))
	if err != nil || string(data) != "keep-me" {
		t.Errorf("existing data was touched: %q, %v", data, err)
	}
	entries, err := os.ReadDir(snapshotDir)
	if err != nil {
		t.Fatalf("reading snapshot dir: %v", err)
	}
	if len(entries) != 0 {
		t.Errorf("snapshot dir has %d entries, want 0", len(entries))
	}
}

func TestRestoreSuccess(t *testing.T) {
	dataDir := t.TempDir()
	writeTestFile(t, filepath.Join(dataDir, "stale"), "partial", 0o600)
	if err := os.MkdirAll(filepath.Join(dataDir, "old"), 0o755); err != nil {
		t.Fatalf("creating stale dir: %v", err)
	}
	writeTestFile(t, filepath.Join(dataDir, "old", "child"), "partial", 0o600)
	snapshotDir := t.TempDir()
	const snapshotData = "snapshot-bytes"
	srv, hits := snapshotServer(t, []byte(snapshotData))
	cfg := baseRestoreConfig(dataDir, snapshotDir, srv.URL)

	var gotName string
	var gotArgs []string
	cfg.Run = func(_ context.Context, name string, args ...string) error {
		gotName = name
		gotArgs = slices.Clone(args)
		if _, err := os.Stat(filepath.Join(dataDir, "stale")); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("data dir was not wiped before etcdutl: %v", err)
		}
		data, err := os.ReadFile(args[2])
		if err != nil {
			t.Errorf("reading downloaded snapshot %s: %v", args[2], err)
		} else if string(data) != snapshotData {
			t.Errorf("snapshot content = %q, want %q", data, snapshotData)
		}
		if err := os.MkdirAll(filepath.Join(dataDir, "member"), 0o755); err != nil {
			t.Errorf("creating member dir: %v", err)
		}
		return nil
	}

	if err := Restore(context.Background(), cfg); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	if hits.Load() != 1 {
		t.Errorf("snapshot downloaded %d times, want 1", hits.Load())
	}
	if gotName != "etcdutl" {
		t.Errorf("command = %q, want etcdutl", gotName)
	}
	wantArgs := []string{
		"snapshot", "restore", filepath.Join(snapshotDir, "snapshot.db"),
		"--data-dir", dataDir,
		"--name", cfg.Name,
		"--initial-cluster", cfg.InitialCluster,
		"--initial-cluster-token", cfg.InitialClusterToken,
		"--initial-advertise-peer-urls", cfg.PeerURL,
	}
	if !slices.Equal(gotArgs, wantArgs) {
		t.Errorf("etcdutl args = %q, want %q", gotArgs, wantArgs)
	}
	if _, err := os.Stat(filepath.Join(dataDir, "member")); err != nil {
		t.Errorf("member dir missing after restore: %v", err)
	}
	entries, err := os.ReadDir(snapshotDir)
	if err != nil {
		t.Fatalf("reading snapshot dir: %v", err)
	}
	if len(entries) != 0 {
		t.Errorf("snapshot dir still has %d entries after restore, want 0", len(entries))
	}
}

func TestRestoreRunFailureWipesDataDir(t *testing.T) {
	dataDir := t.TempDir()
	writeTestFile(t, filepath.Join(dataDir, "stale"), "partial", 0o600)
	snapshotDir := t.TempDir()
	srv, _ := snapshotServer(t, []byte("snapshot"))
	errRun := errors.New("etcdutl failed")
	cfg := baseRestoreConfig(dataDir, snapshotDir, srv.URL)
	cfg.Run = func(context.Context, string, ...string) error {
		writeTestFile(t, filepath.Join(dataDir, "partial"), "half-restored", 0o600)
		return errRun
	}

	err := Restore(context.Background(), cfg)
	if !errors.Is(err, errRun) {
		t.Fatalf("Restore error = %v, want %v", err, errRun)
	}
	info, statErr := os.Stat(dataDir)
	if statErr != nil || !info.IsDir() {
		t.Fatalf("data dir should still exist as a directory: %v", statErr)
	}
	entries, readErr := os.ReadDir(dataDir)
	if readErr != nil {
		t.Fatalf("reading data dir: %v", readErr)
	}
	if len(entries) != 0 {
		t.Errorf("data dir has %d entries after failed restore, want 0", len(entries))
	}
	entries, readErr = os.ReadDir(snapshotDir)
	if readErr != nil {
		t.Fatalf("reading snapshot dir: %v", readErr)
	}
	if len(entries) != 0 {
		t.Errorf("snapshot dir has %d entries after failed restore, want 0", len(entries))
	}
}

func TestRestoreDownloadFailureCleansUp(t *testing.T) {
	dataDir := t.TempDir()
	writeTestFile(t, filepath.Join(dataDir, "stale"), "partial", 0o600)
	snapshotDir := t.TempDir()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		writeBody(w, []byte("no such object"))
	}))
	defer srv.Close()
	ran := false
	cfg := baseRestoreConfig(dataDir, snapshotDir, srv.URL)
	cfg.Run = func(context.Context, string, ...string) error {
		ran = true
		return nil
	}

	err := Restore(context.Background(), cfg)
	if err == nil {
		t.Fatal("Restore should fail when the download fails")
	}
	if !strings.Contains(err.Error(), "404") {
		t.Errorf("error should name the download failure, got %v", err)
	}
	if ran {
		t.Error("etcdutl must not run when the download fails")
	}
	entries, readErr := os.ReadDir(dataDir)
	if readErr != nil {
		t.Fatalf("reading data dir: %v", readErr)
	}
	if len(entries) != 0 {
		t.Errorf("data dir has %d entries, want 0", len(entries))
	}
	entries, readErr = os.ReadDir(snapshotDir)
	if readErr != nil {
		t.Fatalf("reading snapshot dir: %v", readErr)
	}
	if len(entries) != 0 {
		t.Errorf("snapshot dir has %d entries, want 0", len(entries))
	}
}

func TestRestoreValidation(t *testing.T) {
	base := baseRestoreConfig("/unused", "/unused", "https://example.com")
	tests := []struct {
		name   string
		mutate func(*RestoreConfig)
	}{
		{"empty data dir", func(c *RestoreConfig) { c.DataDir = "" }},
		{"root data dir", func(c *RestoreConfig) { c.DataDir = "/" }},
		{"empty snapshot dir", func(c *RestoreConfig) { c.SnapshotDir = "" }},
		{"empty name", func(c *RestoreConfig) { c.Name = "" }},
		{"empty peer url", func(c *RestoreConfig) { c.PeerURL = "" }},
		{"empty initial cluster", func(c *RestoreConfig) { c.InitialCluster = "" }},
		{"empty initial cluster token", func(c *RestoreConfig) { c.InitialClusterToken = "" }},
		{"empty bucket", func(c *RestoreConfig) { c.S3.Bucket = "" }},
		{"empty key", func(c *RestoreConfig) { c.S3.Key = "" }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := base
			tt.mutate(&cfg)
			ran := false
			cfg.Run = func(context.Context, string, ...string) error {
				ran = true
				return nil
			}
			if err := Restore(context.Background(), cfg); err == nil {
				t.Error("Restore should reject the config")
			}
			if ran {
				t.Error("etcdutl must not run for an invalid config")
			}
		})
	}
}

func TestCopySelf(t *testing.T) {
	destDir := t.TempDir()
	dest := filepath.Join(destDir, "etcd-operator")
	if err := CopySelf([]string{dest}); err != nil {
		t.Fatalf("CopySelf: %v", err)
	}
	sourcePath, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	source, err := os.ReadFile(sourcePath)
	if err != nil {
		t.Fatalf("reading source executable: %v", err)
	}
	copied, err := os.ReadFile(dest)
	if err != nil {
		t.Fatalf("reading copied executable: %v", err)
	}
	if !bytes.Equal(copied, source) {
		t.Error("copied executable differs from the current executable")
	}
	info, err := os.Stat(dest)
	if err != nil {
		t.Fatalf("stat copied executable: %v", err)
	}
	if info.Mode().Perm() != 0o755 {
		t.Errorf("mode = %v, want 0755", info.Mode().Perm())
	}
	entries, err := os.ReadDir(destDir)
	if err != nil {
		t.Fatalf("reading destination dir: %v", err)
	}
	if len(entries) != 1 {
		t.Errorf("destination dir has %d entries, want 1", len(entries))
	}

	for name, args := range map[string][]string{
		"no args":    nil,
		"empty dest": {""},
		"two args":   {filepath.Join(destDir, "a"), filepath.Join(destDir, "b")},
	} {
		t.Run(name, func(t *testing.T) {
			if err := CopySelf(args); err == nil {
				t.Error("CopySelf should reject the arguments")
			}
		})
	}
}

const fakeEtcdUTL = `#!/bin/sh
set -eu
if [ "$1" != "snapshot" ] || [ "$2" != "restore" ] || [ "$4" != "--data-dir" ]; then
  echo "unexpected args: $*" >&2
  exit 1
fi
mkdir -p "$5/member"
printf '%s\n' "$*" > "$5/etcdutl.args"
`

func writeFakeEtcdUTL(t *testing.T) string {
	t.Helper()
	binDir := t.TempDir()
	writeTestFile(t, filepath.Join(binDir, "etcdutl"), fakeEtcdUTL, 0o755)
	return binDir
}

func pathGetenv(binDir string) func(string) string {
	return func(key string) string {
		if key == "PATH" {
			return binDir
		}
		return ""
	}
}

func cliArgsFor(dataDir, snapshotDir, endpoint, credentialsDir string) []string {
	return []string{
		"--data-dir", dataDir,
		"--snapshot-dir", snapshotDir,
		"--name", "cluster-0",
		"--initial-cluster", "cluster-0=http://cluster-0:2380",
		"--initial-cluster-token", "token-1",
		"--initial-advertise-peer-urls", "http://cluster-0:2380",
		"--bucket", "bucket",
		"--key", "snapshots/db",
		"--endpoint", endpoint,
		"--region", "us-east-1",
		"--credentials-dir", credentialsDir,
	}
}

func TestCLIEndToEnd(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("fake etcdutl is a POSIX shell script")
	}
	binDir := writeFakeEtcdUTL(t)
	credDir := t.TempDir()
	writeTestFile(t, filepath.Join(credDir, "accessKeyID"), "AKID\n", 0o600)
	writeTestFile(t, filepath.Join(credDir, "secretAccessKey"), "SECRET\n", 0o600)
	writeTestFile(t, filepath.Join(credDir, "sessionToken"), "TOKEN\n", 0o600)

	captured := make(chan capturedRequest, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		captured <- capturedRequest{
			method:  r.Method,
			path:    r.URL.EscapedPath(),
			host:    r.Host,
			headers: r.Header.Clone(),
		}
		writeBody(w, []byte("snapshot-bytes"))
	}))
	defer srv.Close()

	dataDir := filepath.Join(t.TempDir(), "data")
	snapshotDir := t.TempDir()
	args := append(cliArgsFor(dataDir, snapshotDir, srv.URL, credDir),
		"--ca-cert", filepath.Join(t.TempDir(), "missing.crt"))
	var stdout, stderr bytes.Buffer
	if err := CLI(args, &stdout, &stderr, pathGetenv(binDir)); err != nil {
		t.Fatalf("CLI: %v (stderr %s)", err, stderr.String())
	}
	if !strings.Contains(stdout.String(), "snapshot restore complete") {
		t.Errorf("stdout = %q, want completion log", stdout.String())
	}
	req := <-captured
	if req.path != "/bucket/snapshots/db" {
		t.Errorf("request path = %q", req.path)
	}
	auth := req.headers.Get("Authorization")
	if !strings.HasPrefix(auth, "AWS4-HMAC-SHA256 Credential=AKID/") {
		t.Errorf("Authorization = %q, want AKID credential", auth)
	}
	if !strings.Contains(auth, "/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-security-token, Signature=") {
		t.Errorf("Authorization = %q, want signed headers with session token", auth)
	}
	if token := req.headers.Get("X-Amz-Security-Token"); token != "TOKEN" {
		t.Errorf("x-amz-security-token = %q, want TOKEN", token)
	}
	if _, err := os.Stat(filepath.Join(dataDir, "member")); err != nil {
		t.Errorf("fake etcdutl did not create member dir: %v", err)
	}
	argsLog, err := os.ReadFile(filepath.Join(dataDir, "etcdutl.args"))
	if err != nil {
		t.Fatalf("reading etcdutl args log: %v", err)
	}
	if !strings.Contains(string(argsLog), "--initial-advertise-peer-urls http://cluster-0:2380") ||
		!strings.Contains(string(argsLog), "--data-dir "+dataDir) {
		t.Errorf("etcdutl args = %q", argsLog)
	}
	entries, err := os.ReadDir(snapshotDir)
	if err != nil {
		t.Fatalf("reading snapshot dir: %v", err)
	}
	if len(entries) != 0 {
		t.Errorf("snapshot dir has %d entries after CLI restore, want 0", len(entries))
	}
}

func TestCLISkipsAlreadyRestoredAndSessionTokenOptional(t *testing.T) {
	binDir := writeFakeEtcdUTL(t)
	credDir := t.TempDir()
	writeTestFile(t, filepath.Join(credDir, "accessKeyID"), "AKID", 0o600)
	writeTestFile(t, filepath.Join(credDir, "secretAccessKey"), "SECRET", 0o600)
	dataDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dataDir, "member"), 0o755); err != nil {
		t.Fatalf("creating member dir: %v", err)
	}
	writeTestFile(t, filepath.Join(dataDir, "keep"), "keep-me", 0o600)
	snapshotDir := t.TempDir()
	srv, hits := snapshotServer(t, []byte("snapshot"))
	args := cliArgsFor(dataDir, snapshotDir, srv.URL, credDir)
	var stdout, stderr bytes.Buffer
	if err := CLI(args, &stdout, &stderr, pathGetenv(binDir)); err != nil {
		t.Fatalf("CLI: %v (stderr %s)", err, stderr.String())
	}
	if hits.Load() != 0 {
		t.Errorf("snapshot was downloaded %d times, want 0", hits.Load())
	}
	data, err := os.ReadFile(filepath.Join(dataDir, "keep"))
	if err != nil || string(data) != "keep-me" {
		t.Errorf("existing data was touched: %q, %v", data, err)
	}
}

func TestCLICredentialsValidation(t *testing.T) {
	validCreds := t.TempDir()
	writeTestFile(t, filepath.Join(validCreds, "accessKeyID"), "AKID", 0o600)
	writeTestFile(t, filepath.Join(validCreds, "secretAccessKey"), "SECRET", 0o600)
	emptyKey := t.TempDir()
	writeTestFile(t, filepath.Join(emptyKey, "accessKeyID"), " \n", 0o600)
	writeTestFile(t, filepath.Join(emptyKey, "secretAccessKey"), "SECRET", 0o600)
	noSecret := t.TempDir()
	writeTestFile(t, filepath.Join(noSecret, "accessKeyID"), "AKID", 0o600)

	tests := []struct {
		name           string
		credentialsDir string
	}{
		{"missing dir", filepath.Join(t.TempDir(), "does-not-exist")},
		{"empty dir", t.TempDir()},
		{"empty access key", emptyKey},
		{"missing secret key", noSecret},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dataDir := t.TempDir()
			args := cliArgsFor(dataDir, t.TempDir(), "https://example.com", tt.credentialsDir)
			var stdout, stderr bytes.Buffer
			if err := CLI(args, &stdout, &stderr, pathGetenv(t.TempDir())); err == nil {
				t.Error("CLI should fail for invalid credentials")
			}
		})
	}

	t.Run("empty credentials dir flag", func(t *testing.T) {
		args := cliArgsFor(t.TempDir(), t.TempDir(), "https://example.com", "")
		var stdout, stderr bytes.Buffer
		if err := CLI(args, &stdout, &stderr, pathGetenv(t.TempDir())); err == nil {
			t.Error("CLI should fail when --credentials-dir is empty")
		}
	})
}

func TestCLIRejectsBadFlagsAndConfig(t *testing.T) {
	credDir := t.TempDir()
	writeTestFile(t, filepath.Join(credDir, "accessKeyID"), "AKID", 0o600)
	writeTestFile(t, filepath.Join(credDir, "secretAccessKey"), "SECRET", 0o600)

	t.Run("unknown flag", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		if err := CLI([]string{"--unknown"}, &stdout, &stderr, pathGetenv(t.TempDir())); err == nil {
			t.Error("CLI should reject an unknown flag")
		}
	})
	t.Run("positional argument", func(t *testing.T) {
		args := append(cliArgsFor(t.TempDir(), t.TempDir(), "https://example.com", credDir), "extra")
		var stdout, stderr bytes.Buffer
		if err := CLI(args, &stdout, &stderr, pathGetenv(t.TempDir())); err == nil {
			t.Error("CLI should reject unexpected positional arguments")
		}
	})
	t.Run("missing required config", func(t *testing.T) {
		dataDir := filepath.Join(t.TempDir(), "data")
		args := []string{
			"--data-dir", dataDir,
			"--snapshot-dir", t.TempDir(),
			"--name", "cluster-0",
			"--initial-cluster", "cluster-0=http://cluster-0:2380",
			"--initial-cluster-token", "token-1",
			"--initial-advertise-peer-urls", "http://cluster-0:2380",
			"--endpoint", "https://example.com",
			"--credentials-dir", credDir,
		}
		var stdout, stderr bytes.Buffer
		if err := CLI(args, &stdout, &stderr, pathGetenv(writeFakeEtcdUTL(t))); err == nil {
			t.Error("CLI should fail when bucket and key are missing")
		}
		if _, err := os.Stat(dataDir); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("data dir should not be created on validation failure: %v", err)
		}
	})
	t.Run("missing etcdutl", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("POSIX shell fixture")
		}
		// The restore reaches etcdutl only after downloading; point the endpoint
		// at a server and use an empty PATH so lookup fails before execution.
		srv, _ := snapshotServer(t, []byte("snapshot"))
		args := cliArgsFor(filepath.Join(t.TempDir(), "data"), t.TempDir(), srv.URL, credDir)
		var stdout, stderr bytes.Buffer
		err := CLI(args, &stdout, &stderr, pathGetenv(t.TempDir()))
		if err == nil {
			t.Fatal("CLI should fail when etcdutl is not in PATH")
		}
	})
}

func TestLookPathFallsBackToProcessPATH(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("executable bit check is POSIX")
	}
	binDir := writeFakeEtcdUTL(t)
	t.Setenv("PATH", binDir)
	found, err := lookPath("etcdutl", "")
	if err != nil {
		t.Fatalf("lookPath with empty PATH: %v", err)
	}
	if found != filepath.Join(binDir, "etcdutl") {
		t.Errorf("lookPath = %q", found)
	}
	if _, err := exec.LookPath(found); err != nil {
		t.Errorf("lookPath result is not executable: %v", err)
	}
}
