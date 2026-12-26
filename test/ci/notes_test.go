package ci

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// threeSections is a changelog whose v0.1.0 section lies between an
// Unreleased one and an older one; every body carries a line of its own and
// third-level headings.
const threeSections = `# Changelog

## Unreleased

### Added

- UNRELEASED: in no release

## v0.1.0

### Added

- V0.1.0: the first line

### Operating

- V0.1.0: the second line

## v0.0.9

### Added

- V0.0.9: the older line
`

// bracketedLast carries its heading in the bracketed form, after the section
// of the release candidate of the same version, and ends the file.
const bracketedLast = `## v0.1.0-rc.1

- V0.1.0-RC.1: the rehearsal

## [v0.1.0] - 2026-12-26

- V0.1.0: the release

`

// TestNotesPrintTheSectionOfTheTag proves the release notes are the body of
// the tag's section alone: not its heading, nothing of a neighbouring
// section, no blank line at either end.
func TestNotesPrintTheSectionOfTheTag(t *testing.T) {
	tests := []struct {
		name      string
		changelog string
		want      string
	}{
		{
			name:      "between Unreleased and an older version",
			changelog: threeSections,
			want: `### Added

- V0.1.0: the first line

### Operating

- V0.1.0: the second line
`,
		},
		{
			name:      "bracketed heading, after the release candidate, last in the file",
			changelog: bracketedLast,
			want:      "- V0.1.0: the release\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stdout, stderr, code := runNotes(t, t.TempDir(), "v0.1.0", writeChangelog(t, tt.changelog))
			if code != 0 {
				t.Fatalf("exit code %d, stderr:\n%s", code, stderr)
			}
			if stdout != tt.want {
				t.Errorf("stdout %q, want %q", stdout, tt.want)
			}
		})
	}
}

// TestNotesFailOnATagWithoutASection proves a tag that has no section stops
// the release: non-zero, nothing for the Release notes, and the tag named.
func TestNotesFailOnATagWithoutASection(t *testing.T) {
	stdout, stderr, code := runNotes(t, t.TempDir(), "v9.9.9", writeChangelog(t, threeSections))
	if code == 0 {
		t.Errorf("exit code 0 for a tag without a section, stdout:\n%s", stdout)
	}
	if stdout != "" {
		t.Errorf("stdout %q, want nothing", stdout)
	}
	if !strings.Contains(stderr, "v9.9.9") {
		t.Errorf("stderr %q does not name the tag", stderr)
	}
}

// TestNotesReadTheChangelogOfTheRepository proves the file argument is
// optional: without it the script reads the CHANGELOG.md at the root of the
// repository it lives in, whatever the working directory, and finds the
// notes of the version this repository is released as.
func TestNotesReadTheChangelogOfTheRepository(t *testing.T) {
	elsewhere := t.TempDir()
	stdout, stderr, code := runNotes(t, elsewhere, "v0.1.0")
	if code != 0 {
		t.Fatalf("exit code %d, stderr:\n%s", code, stderr)
	}
	if stdout == "" {
		t.Fatal("nothing printed for v0.1.0")
	}
	root := filepath.Join(filepath.Dir(notesScript(t)), "..", "..")
	explicit, stderr, code := runNotes(t, elsewhere, "v0.1.0", filepath.Join(root, "CHANGELOG.md"))
	if code != 0 {
		t.Fatalf("exit code %d with the file named, stderr:\n%s", code, stderr)
	}
	if stdout != explicit {
		t.Errorf("without the file %q, with it %q", stdout, explicit)
	}
}

// TestNotesRefuseAWrongNumberOfArguments proves the script takes one tag and
// at most one file, and prints the usage instead of notes otherwise.
func TestNotesRefuseAWrongNumberOfArguments(t *testing.T) {
	for _, args := range [][]string{nil, {"v0.1.0", "a", "b"}} {
		stdout, stderr, code := runNotes(t, t.TempDir(), args...)
		if code == 0 {
			t.Errorf("exit code 0 for %q, stdout:\n%s", args, stdout)
		}
		if stdout != "" {
			t.Errorf("stdout %q for %q, want nothing", stdout, args)
		}
		if !strings.Contains(stderr, "usage") {
			t.Errorf("stderr %q for %q does not show the usage", stderr, args)
		}
	}
}

// notesScript is the script the release workflow reads a tag's notes with,
// found from this file so that nothing depends on the working directory.
func notesScript(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("finding this file")
	}
	return filepath.Join(filepath.Dir(file), "..", "..", "deploy", "release", "notes.sh")
}

// writeChangelog writes content to a changelog in a directory of its own and
// returns its path.
func writeChangelog(t *testing.T, content string) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), "CHANGELOG.md")
	if err := os.WriteFile(file, []byte(content), 0o600); err != nil {
		t.Fatalf("writing the changelog: %v", err)
	}
	return file
}

// runNotes runs the script with args, from dir, and returns what it printed,
// on stdout and on stderr, and its exit code.
func runNotes(t *testing.T, dir string, args ...string) (stdout, stderr string, code int) {
	t.Helper()
	cmd := exec.Command(notesScript(t), args...)
	cmd.Dir = dir
	var out, errOut bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &errOut
	err := cmd.Run()
	if err == nil {
		return out.String(), errOut.String(), 0
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("running %s: %v", notesScript(t), err)
	}
	return out.String(), errOut.String(), exitErr.ExitCode()
}
