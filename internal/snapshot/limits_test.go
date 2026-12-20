package snapshot

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestCredentialFilesAreBounded(t *testing.T) {
	dir := t.TempDir()
	writeTestFile(t, filepath.Join(dir, "accessKeyID"), strings.Repeat("a", maxConfigFileSize+1), 0o600)
	if _, _, _, err := readCredentials(dir); err == nil {
		t.Error("an oversized credential file should be refused")
	}
}

// The cap is a cap: a file of exactly the cap is read, one byte more is not.
func TestConfigFileOfExactlyTheCapIsRead(t *testing.T) {
	dir := t.TempDir()
	exact := filepath.Join(dir, "exact.pem")
	writeTestFile(t, exact, strings.Repeat("A", maxConfigFileSize), 0o600)
	data, err := readFileLimited(exact)
	if err != nil {
		t.Fatalf("a file of exactly %d bytes should be read: %v", maxConfigFileSize, err)
	}
	if len(data) != maxConfigFileSize {
		t.Errorf("read %d bytes, want %d", len(data), maxConfigFileSize)
	}
}

// A region that is one character too long is one validation problem, and
// still refused.
func TestObjectURLRefusesARegionOfOneProblem(t *testing.T) {
	cfg := S3Config{Bucket: "backups", Key: "etcd/db", Region: strings.Repeat("a", 64)}
	if _, err := ObjectURL(cfg); err == nil {
		t.Error("a region longer than a DNS label should be refused")
	}
}

func TestReadPEMAndCACertAreBounded(t *testing.T) {
	dir := t.TempDir()
	oversized := filepath.Join(dir, "oversized.pem")
	writeTestFile(t, oversized, strings.Repeat("A", maxConfigFileSize+1), 0o600)
	if _, err := readPEM(oversized, "trust bundle"); err == nil {
		t.Error("readPEM should refuse an oversized file")
	}
	if _, err := readCACert(oversized); err == nil {
		t.Error("readCACert should refuse an oversized file")
	}
}
