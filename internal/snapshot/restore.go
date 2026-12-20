package snapshot

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

const (
	// maxConfigFileSize bounds every configuration file the agent reads from
	// a mounted volume: a Kubernetes Secret is at most 1 MiB, and a larger
	// file is refused rather than read into memory.
	maxConfigFileSize = 1 << 20
	// defaultRestoreTimeout bounds the download and restore of a snapshot
	// when --timeout is not set.
	defaultRestoreTimeout = 30 * time.Minute
)

// RestoreConfig says where the snapshot goes and how to restore it.
type RestoreConfig struct {
	DataDir, SnapshotDir                               string // /var/lib/etcd, /snapshot
	Name, PeerURL, InitialCluster, InitialClusterToken string
	S3                                                 S3Config
	CACert                                             []byte
	// Run executes etcdutl; nil uses exec.CommandContext(ctx, name, args...).
	// Test hook.
	Run func(ctx context.Context, name string, args ...string) error
}

// Restore downloads the snapshot and restores it into DataDir unless
// DataDir/member exists.
func Restore(ctx context.Context, cfg RestoreConfig) (err error) {
	if err := validateRestoreConfig(cfg); err != nil {
		return err
	}
	if ctx == nil {
		return errors.New("restore: nil context")
	}
	memberDir := filepath.Join(cfg.DataDir, "member")
	if _, statErr := os.Stat(memberDir); statErr == nil {
		return nil
	} else if !errors.Is(statErr, fs.ErrNotExist) {
		return fmt.Errorf("restore: stat %s: %w", memberDir, statErr)
	}
	if err := wipeDataDir(cfg.DataDir); err != nil {
		return err
	}
	if err := os.MkdirAll(cfg.SnapshotDir, 0o755); err != nil {
		return fmt.Errorf("restore: create snapshot dir: %w", err)
	}
	tmp, err := os.CreateTemp(cfg.SnapshotDir, ".snapshot-*.tmp")
	if err != nil {
		return fmt.Errorf("restore: create snapshot file: %w", err)
	}
	tmpName := tmp.Name()

	downloadErr := Download(ctx, cfg.S3, cfg.CACert, tmp)
	closeErr := tmp.Close()
	if downloadErr != nil || closeErr != nil {
		var errs []error
		if downloadErr != nil {
			errs = append(errs, fmt.Errorf("restore: download snapshot: %w", downloadErr))
		}
		if closeErr != nil {
			errs = append(errs, fmt.Errorf("restore: close snapshot file: %w", closeErr))
		}
		if removeErr := removeFile(tmpName); removeErr != nil {
			errs = append(errs, fmt.Errorf("restore: remove snapshot temp file: %w", removeErr))
		}
		return errors.Join(errs...)
	}

	snapshotPath := filepath.Join(cfg.SnapshotDir, "snapshot.db")
	if err := os.Rename(tmpName, snapshotPath); err != nil {
		renameErr := fmt.Errorf("restore: install snapshot file: %w", err)
		if removeErr := removeFile(tmpName); removeErr != nil {
			renameErr = errors.Join(renameErr, fmt.Errorf("restore: remove snapshot temp file: %w", removeErr))
		}
		return renameErr
	}
	defer func() {
		if removeErr := removeFile(snapshotPath); removeErr != nil {
			err = errors.Join(err, fmt.Errorf("restore: remove snapshot file: %w", removeErr))
		}
	}()

	run := cfg.Run
	if run == nil {
		run = runCommand
	}
	args := []string{
		"snapshot", "restore", snapshotPath,
		"--data-dir", cfg.DataDir,
		"--name", cfg.Name,
		"--initial-cluster", cfg.InitialCluster,
		"--initial-cluster-token", cfg.InitialClusterToken,
		"--initial-advertise-peer-urls", cfg.PeerURL,
	}
	if runErr := run(ctx, "etcdutl", args...); runErr != nil {
		wipeErr := wipeDataDir(cfg.DataDir)
		return errors.Join(fmt.Errorf("restore: etcdutl snapshot restore: %w", runErr), wipeErr)
	}
	return nil
}

func validateRestoreConfig(cfg RestoreConfig) error {
	if cfg.DataDir == "" {
		return errors.New("restore: data dir is empty")
	}
	if filepath.Clean(cfg.DataDir) == "/" {
		return fmt.Errorf("restore: refusing to use %q as data dir", cfg.DataDir)
	}
	for _, field := range []struct {
		name string
		val  string
	}{
		{"snapshot dir", cfg.SnapshotDir},
		{"name", cfg.Name},
		{"peer URL", cfg.PeerURL},
		{"initial cluster", cfg.InitialCluster},
		{"initial cluster token", cfg.InitialClusterToken},
		{"bucket", cfg.S3.Bucket},
		{"key", cfg.S3.Key},
	} {
		if field.val == "" {
			return fmt.Errorf("restore: %s is empty", field.name)
		}
	}
	return nil
}

func wipeDataDir(dir string) error {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("restore: read data dir %s: %w", dir, err)
	}
	for _, entry := range entries {
		path := filepath.Join(dir, entry.Name())
		// RemoveAll does not follow a symlink; it removes the link itself.
		if err := os.RemoveAll(path); err != nil {
			return fmt.Errorf("restore: remove %s: %w", path, err)
		}
	}
	return nil
}

func removeFile(path string) error {
	err := os.Remove(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return err
}

func runCommand(ctx context.Context, name string, args ...string) error {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

// CLI runs the snapshot-restore subcommand with flags. getenv resolves PATH
// when locating etcdutl; nil falls back to os.Getenv.
func CLI(args []string, stdout, stderr io.Writer, getenv func(string) string) error {
	flags := flag.NewFlagSet("snapshot-restore", flag.ContinueOnError)
	flags.SetOutput(stderr)
	dataDir := flags.String("data-dir", "/var/lib/etcd", "etcd data directory")
	snapshotDir := flags.String("snapshot-dir", "/snapshot", "directory holding the downloaded snapshot")
	name := flags.String("name", "", "etcd member name")
	initialCluster := flags.String("initial-cluster", "", "initial cluster members, name=peerURL separated by commas")
	initialClusterToken := flags.String("initial-cluster-token", "", "initial cluster token")
	peerURL := flags.String("initial-advertise-peer-urls", "", "advertised peer URL")
	bucket := flags.String("bucket", "", "S3 bucket")
	key := flags.String("key", "", "S3 object key")
	endpoint := flags.String("endpoint", "", "S3-compatible endpoint URL; empty selects AWS S3")
	region := flags.String("region", "", "AWS region; empty defaults to us-east-1")
	credentialsDir := flags.String("credentials-dir", "", "directory with accessKeyID, secretAccessKey and optional sessionToken files")
	caCertPath := flags.String("ca-cert", "", "PEM CA certificate for the S3 endpoint")
	timeout := flags.Duration("timeout", defaultRestoreTimeout, "how long the download and restore may take")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("snapshot-restore: unexpected arguments: %s", strings.Join(flags.Args(), " "))
	}

	accessKeyID, secretAccessKey, sessionToken, err := readCredentials(*credentialsDir)
	if err != nil {
		return fmt.Errorf("snapshot-restore: %w", err)
	}
	caCert, err := readCACert(*caCertPath)
	if err != nil {
		return fmt.Errorf("snapshot-restore: %w", err)
	}

	cfg := RestoreConfig{
		DataDir:             *dataDir,
		SnapshotDir:         *snapshotDir,
		Name:                *name,
		PeerURL:             *peerURL,
		InitialCluster:      *initialCluster,
		InitialClusterToken: *initialClusterToken,
		S3: S3Config{
			Bucket:          *bucket,
			Key:             *key,
			Endpoint:        *endpoint,
			Region:          *region,
			AccessKeyID:     accessKeyID,
			SecretAccessKey: secretAccessKey,
			SessionToken:    sessionToken,
		},
		CACert: caCert,
		Run:    commandRunner(stdout, stderr, getenv),
	}
	out := log.New(stdout, "", 0)
	errOut := log.New(stderr, "", 0)
	// Kubernetes stops an init container with SIGTERM before SIGKILL: cancel
	// the download and etcdutl so the data directory is not left partial.
	signalCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(signalCtx, *timeout)
	defer cancel()
	if err := Restore(ctx, cfg); err != nil {
		errOut.Printf("snapshot-restore: %v", err)
		return err
	}
	out.Printf("snapshot restore complete: %s/%s", *bucket, *key)
	return nil
}

func readCredentials(dir string) (accessKeyID, secretAccessKey, sessionToken string, err error) {
	if dir == "" {
		return "", "", "", errors.New("credentials dir is empty")
	}
	info, err := os.Stat(dir)
	if err != nil {
		return "", "", "", fmt.Errorf("credentials dir %s: %w", dir, err)
	}
	if !info.IsDir() {
		return "", "", "", fmt.Errorf("credentials dir %s is not a directory", dir)
	}
	accessKeyID, err = readCredentialFile(dir, "accessKeyID", false)
	if err != nil {
		return "", "", "", err
	}
	if accessKeyID == "" {
		return "", "", "", errors.New("accessKeyID is empty")
	}
	secretAccessKey, err = readCredentialFile(dir, "secretAccessKey", false)
	if err != nil {
		return "", "", "", err
	}
	if secretAccessKey == "" {
		return "", "", "", errors.New("secretAccessKey is empty")
	}
	sessionToken, err = readCredentialFile(dir, "sessionToken", true)
	if err != nil {
		return "", "", "", err
	}
	return accessKeyID, secretAccessKey, sessionToken, nil
}

func readCredentialFile(dir, name string, optional bool) (string, error) {
	path := filepath.Join(dir, name)
	data, err := readFileLimited(path)
	if err != nil {
		if optional && errors.Is(err, fs.ErrNotExist) {
			return "", nil
		}
		return "", fmt.Errorf("read %s: %w", path, err)
	}
	return strings.TrimSpace(string(data)), nil
}

func readCACert(path string) ([]byte, error) {
	if path == "" {
		return nil, nil
	}
	data, err := readFileLimited(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("read CA certificate %s: %w", path, err)
	}
	return data, nil
}

// readFileLimited reads a configuration file with a size cap.
func readFileLimited(path string) ([]byte, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() {
		// Read-only file; a close failure changes nothing.
		_ = file.Close()
	}()
	data, err := io.ReadAll(io.LimitReader(file, maxConfigFileSize+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxConfigFileSize {
		return nil, fmt.Errorf("%s is larger than %d bytes", path, maxConfigFileSize)
	}
	return data, nil
}

func commandRunner(stdout, stderr io.Writer, getenv func(string) string) func(context.Context, string, ...string) error {
	return func(ctx context.Context, name string, args ...string) error {
		pathEnv := ""
		if getenv != nil {
			pathEnv = getenv("PATH")
		}
		resolved, err := lookPath(name, pathEnv)
		if err != nil {
			return err
		}
		cmd := exec.CommandContext(ctx, resolved, args...)
		cmd.Stdout = stdout
		cmd.Stderr = stderr
		return cmd.Run()
	}
}

func lookPath(name, pathEnv string) (string, error) {
	if strings.ContainsRune(name, os.PathSeparator) {
		return name, nil
	}
	if pathEnv == "" {
		pathEnv = os.Getenv("PATH")
	}
	for _, dir := range filepath.SplitList(pathEnv) {
		if dir == "" {
			dir = "."
		}
		candidate := filepath.Join(dir, name)
		info, err := os.Stat(candidate)
		if err == nil && !info.IsDir() && info.Mode()&0o111 != 0 {
			return candidate, nil
		}
	}
	return "", fmt.Errorf("snapshot-restore: find %s in PATH: %w", name, exec.ErrNotFound)
}

// CopySelf copies the current executable to args[0] with mode 0755.
func CopySelf(args []string) (err error) {
	if len(args) != 1 || args[0] == "" {
		return errors.New("copy-self: requires exactly one destination path")
	}
	dest := args[0]
	sourcePath, err := os.Executable()
	if err != nil {
		return fmt.Errorf("copy-self: locate executable: %w", err)
	}
	source, err := os.Open(sourcePath)
	if err != nil {
		return fmt.Errorf("copy-self: open %s: %w", sourcePath, err)
	}
	defer func() {
		if closeErr := source.Close(); closeErr != nil && err == nil {
			err = fmt.Errorf("copy-self: close %s: %w", sourcePath, closeErr)
		}
	}()

	tmp, err := os.CreateTemp(filepath.Dir(dest), ".copy-self-*")
	if err != nil {
		return fmt.Errorf("copy-self: create temp file for %s: %w", dest, err)
	}
	tmpName := tmp.Name()
	defer func() {
		if tmpName == "" {
			return
		}
		if closeErr := tmp.Close(); closeErr != nil && err == nil {
			err = fmt.Errorf("copy-self: close %s: %w", tmpName, closeErr)
		}
		if removeErr := removeFile(tmpName); removeErr != nil && err == nil {
			err = fmt.Errorf("copy-self: remove %s: %w", tmpName, removeErr)
		}
	}()

	if _, err := io.Copy(tmp, source); err != nil {
		return fmt.Errorf("copy-self: copy to %s: %w", tmpName, err)
	}
	if err := tmp.Chmod(0o755); err != nil {
		return fmt.Errorf("copy-self: chmod %s: %w", tmpName, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("copy-self: close %s: %w", tmpName, err)
	}
	if err := os.Rename(tmpName, dest); err != nil {
		return fmt.Errorf("copy-self: rename to %s: %w", dest, err)
	}
	tmpName = ""
	return nil
}
