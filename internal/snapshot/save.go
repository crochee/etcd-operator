package snapshot

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

const (
	// terminationMessagePath is where Kubernetes reads the termination
	// message of a container.
	terminationMessagePath = "/dev/termination-log"
	// maxTerminationMessage is what Kubernetes reads from that path.
	maxTerminationMessage = 4 << 10
	// defaultSaveTimeout bounds a whole snapshot: a large database streams
	// for minutes.
	defaultSaveTimeout = 30 * time.Minute
	// saveDialTimeout is how long the client takes to settle its connection
	// before its first call.
	saveDialTimeout = 5 * time.Second
	// saveStatusTimeout bounds reaching the member: one that does not answer
	// its status in this long is not going to, and a snapshot Job that waits
	// for it holds the snapshots of the whole cluster.
	saveStatusTimeout = 30 * time.Second
)

// SaveConfig says which member to snapshot and where the snapshot goes: the
// S3 object when S3.Bucket is set, the file at File otherwise.
type SaveConfig struct {
	// Endpoint is the client URL of the member.
	Endpoint string
	// CA, Certificate and Key are the trust bundle of the member and the
	// client certificate to reach it with, as PEM.
	CA, Certificate, Key []byte
	// S3 is the object the snapshot is uploaded to.
	S3 S3Config
	// S3CACert is the PEM CA certificate of the S3 endpoint, when it has one
	// of its own.
	S3CACert []byte
	// File is the path the snapshot is written to.
	File string
}

// Result is what a snapshot is: its size, and the revision of the member when
// it was taken.
type Result struct {
	SizeBytes int64 `json:"sizeBytes"`
	Revision  int64 `json:"revision"`
}

// Save takes one snapshot of the member and writes it to the target. The
// revision is the one the member reported just before the snapshot.
func Save(ctx context.Context, cfg SaveConfig) (Result, error) {
	if err := validateSaveConfig(cfg); err != nil {
		return Result{}, err
	}
	if ctx == nil {
		return Result{}, errors.New("snapshot-save: nil context")
	}
	client, err := dialMember(cfg)
	if err != nil {
		return Result{}, err
	}
	defer func() {
		// Closing the client only releases the connection to the member.
		_ = client.Close()
	}()

	statusCtx, cancel := context.WithTimeout(ctx, saveStatusTimeout)
	defer cancel()
	status, err := client.Status(statusCtx, cfg.Endpoint)
	if err != nil {
		return Result{}, fmt.Errorf("snapshot-save: status of %s: %w", cfg.Endpoint, err)
	}
	response, err := client.SnapshotWithVersion(ctx)
	if err != nil {
		return Result{}, fmt.Errorf("snapshot-save: snapshot of %s: %w", cfg.Endpoint, err)
	}
	defer func() {
		// Closing the stream releases the member; a snapshot that was written
		// is not changed by it.
		_ = response.Snapshot.Close()
	}()

	sizeBytes, err := writeSnapshot(ctx, cfg, response.Snapshot)
	if err != nil {
		return Result{}, err
	}
	return Result{SizeBytes: sizeBytes, Revision: status.Header.GetRevision()}, nil
}

func validateSaveConfig(cfg SaveConfig) error {
	if cfg.Endpoint == "" {
		return errors.New("snapshot-save: endpoint is empty")
	}
	object := cfg.S3.Bucket != "" || cfg.S3.Key != ""
	file := cfg.File != ""
	switch {
	case object && file:
		return errors.New("snapshot-save: two targets: the S3 object and the file are both set")
	case !object && !file:
		return errors.New("snapshot-save: no target: set the S3 object or the file")
	}
	return nil
}

// dialMember opens the etcd client of the member: the trust bundle is the
// only authority, and the certificate is the credential.
func dialMember(cfg SaveConfig) (*clientv3.Client, error) {
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(cfg.CA) {
		return nil, errors.New("snapshot-save: the trust bundle holds no certificate")
	}
	pair, err := tls.X509KeyPair(cfg.Certificate, cfg.Key)
	if err != nil {
		return nil, fmt.Errorf("snapshot-save: the client certificate: %w", err)
	}
	client, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{cfg.Endpoint},
		TLS:         &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots, Certificates: []tls.Certificate{pair}},
		DialTimeout: saveDialTimeout,
		Logger:      zap.NewNop(),
	})
	if err != nil {
		return nil, fmt.Errorf("snapshot-save: opening the etcd client: %w", err)
	}
	return client, nil
}

// writeSnapshot streams the snapshot into the target and returns its size.
func writeSnapshot(ctx context.Context, cfg SaveConfig, snapshot io.Reader) (int64, error) {
	if cfg.File != "" {
		return writeSnapshotFile(cfg.File, snapshot)
	}
	counted := &countingReader{r: snapshot}
	if err := Upload(ctx, cfg.S3, cfg.S3CACert, counted); err != nil {
		return 0, fmt.Errorf("snapshot-save: upload to %s/%s: %w", cfg.S3.Bucket, cfg.S3.Key, err)
	}
	return counted.n, nil
}

// writeSnapshotFile writes the snapshot to path through a temporary file of
// the same directory, so the path never holds half a snapshot.
func writeSnapshotFile(path string, snapshot io.Reader) (int64, error) {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".snapshot-*.tmp")
	if err != nil {
		return 0, fmt.Errorf("snapshot-save: create snapshot file %s: %w", path, err)
	}
	tmpName := tmp.Name()
	size, err := fillAndClose(tmp, path, snapshot)
	if err == nil {
		if err = os.Rename(tmpName, path); err != nil {
			err = fmt.Errorf("snapshot-save: install snapshot file %s: %w", path, err)
		}
	}
	if err != nil {
		// Whatever went wrong, the temporary file never stays behind.
		return 0, errors.Join(err, removeFile(tmpName))
	}
	return size, nil
}

// fillAndClose copies the snapshot into file and closes it, reporting a
// failure of either: a snapshot whose data did not all reach the file is not
// a snapshot.
func fillAndClose(file *os.File, path string, snapshot io.Reader) (int64, error) {
	size, copyErr := io.Copy(file, snapshot)
	closeErr := file.Close()
	if copyErr == nil && closeErr == nil {
		return size, nil
	}
	var errs []error
	if copyErr != nil {
		errs = append(errs, fmt.Errorf("snapshot-save: write snapshot file %s: %w", path, copyErr))
	}
	if closeErr != nil {
		errs = append(errs, fmt.Errorf("snapshot-save: close snapshot file %s: %w", path, closeErr))
	}
	return 0, errors.Join(errs...)
}

// countingReader counts the bytes that go through it.
type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

// SaveCLI runs the snapshot-save subcommand with flags.
func SaveCLI(args []string, stdout, stderr io.Writer) error {
	flags := flag.NewFlagSet("snapshot-save", flag.ContinueOnError)
	flags.SetOutput(stderr)
	endpoint := flags.String("endpoint", "", "client URL of the etcd member to snapshot")
	caCertPath := flags.String("ca-cert", "", "PEM trust bundle of the member")
	clientCertPath := flags.String("client-cert", "", "PEM client certificate the member authenticates")
	clientKeyPath := flags.String("client-key", "", "PEM key of the client certificate")
	output := flags.String("output", "", "file the snapshot is written to; exclusive with --bucket and --key")
	bucket := flags.String("bucket", "", "S3 bucket")
	key := flags.String("key", "", "S3 object key")
	s3Endpoint := flags.String("s3-endpoint", "", "S3-compatible endpoint URL; empty selects AWS S3")
	region := flags.String("region", "", "AWS region; empty defaults to us-east-1")
	credentialsDir := flags.String("credentials-dir", "", "directory with accessKeyID, secretAccessKey and optional sessionToken files")
	s3CACertPath := flags.String("s3-ca-cert", "", "PEM CA certificate for the S3 endpoint")
	terminationMessage := flags.String("termination-message", terminationMessagePath, "path Kubernetes reads the termination message from")
	timeout := flags.Duration("timeout", defaultSaveTimeout, "how long the whole snapshot may take")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("snapshot-save: unexpected arguments: %s", strings.Join(flags.Args(), " "))
	}

	cfg := SaveConfig{
		Endpoint: *endpoint,
		File:     *output,
		S3: S3Config{
			Bucket:   *bucket,
			Key:      *key,
			Endpoint: *s3Endpoint,
			Region:   *region,
		},
	}
	if err := validateSaveConfig(cfg); err != nil {
		return err
	}
	var err error
	if cfg.CA, err = readPEM(*caCertPath, "trust bundle"); err != nil {
		return err
	}
	if cfg.Certificate, err = readPEM(*clientCertPath, "client certificate"); err != nil {
		return err
	}
	if cfg.Key, err = readPEM(*clientKeyPath, "client key"); err != nil {
		return err
	}
	if cfg.File == "" {
		accessKeyID, secretAccessKey, sessionToken, err := readCredentials(*credentialsDir)
		if err != nil {
			return fmt.Errorf("snapshot-save: %w", err)
		}
		cfg.S3.AccessKeyID, cfg.S3.SecretAccessKey, cfg.S3.SessionToken = accessKeyID, secretAccessKey, sessionToken
		if cfg.S3CACert, err = readCACert(*s3CACertPath); err != nil {
			return fmt.Errorf("snapshot-save: %w", err)
		}
	}

	// Kubernetes stops a Job Pod with SIGTERM before SIGKILL: cancel the
	// transfer so the temporary file and half-written object are cleaned up.
	signalCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(signalCtx, *timeout)
	defer cancel()
	result, err := Save(ctx, cfg)
	if err != nil {
		return err
	}
	if err := writeTerminationMessage(*terminationMessage, result); err != nil {
		return err
	}
	log.New(stdout, "", 0).Printf("snapshot save complete: %d bytes at revision %d", result.SizeBytes, result.Revision)
	return nil
}

// readPEM reads a file the snapshot cannot be taken without.
func readPEM(path, name string) ([]byte, error) {
	if path == "" {
		return nil, fmt.Errorf("snapshot-save: %s is empty", name)
	}
	data, err := readFileLimited(path)
	if err != nil {
		return nil, fmt.Errorf("snapshot-save: read %s %s: %w", name, path, err)
	}
	return data, nil
}

// writeTerminationMessage writes the result where Kubernetes reads the
// termination message of the container.
func writeTerminationMessage(path string, result Result) error {
	data, err := json.Marshal(result)
	if err != nil {
		return fmt.Errorf("snapshot-save: encode the termination message: %w", err)
	}
	if len(data) > maxTerminationMessage {
		return fmt.Errorf("snapshot-save: the termination message is %d bytes, Kubernetes reads %d", len(data), maxTerminationMessage)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		return fmt.Errorf("snapshot-save: write the termination message %s: %w", path, err)
	}
	return nil
}
