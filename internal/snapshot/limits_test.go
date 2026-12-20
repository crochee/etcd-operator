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
