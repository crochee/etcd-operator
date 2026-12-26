package ci

import (
	"maps"
	"slices"
	"strings"
	"testing"
)

// TestAReleasePublishesOnlyAfterTheEndToEnd proves the release workflow is
// started only by a pushed v* tag, runs the end-to-end workflow before it
// publishes, keeps the workflow read-only by default and gives the release job
// alone the write scopes it needs, one run per ref at a time.
func TestAReleasePublishesOnlyAfterTheEndToEnd(t *testing.T) {
	release, ok := loadWorkflows(t)["release.yml"]
	if !ok {
		t.Fatal("release.yml is missing: pushing a v* tag would release nothing")
	}
	triggers := triggersOf(release)
	if got := slices.Sorted(maps.Keys(triggers)); !slices.Equal(got, []string{"push"}) {
		t.Errorf("release.yml is triggered by %v, want exactly [push]", got)
	}
	push, _ := triggers["push"].(map[string]any)
	if got := stringsOf(push["tags"]); !slices.Equal(got, []string{"v*"}) {
		t.Errorf("release.yml push tags are %v, want [v*]", got)
	}
	if _, ok := push["branches"]; ok {
		t.Error("release.yml push filters by branches: a branch push must not release")
	}
	concurrency, _ := release["concurrency"].(map[string]any)
	group, _ := concurrency["group"].(string)
	if !strings.Contains(group, "github.ref") {
		t.Errorf("release.yml concurrency group is %q, want one per ref: two pushes of one tag must not publish at once", group)
	}
	if cancel, _ := concurrency["cancel-in-progress"].(bool); cancel {
		t.Error("release.yml cancels a run in progress: a re-pushed tag must not cut a publication short")
	}
	permissions, _ := release["permissions"].(map[string]any)
	if verb, _ := permissions["contents"].(string); verb != "read" {
		t.Errorf("release.yml grants contents %v by default, want read", permissions["contents"])
	}
	for scope, verb := range permissions {
		if verb != "read" {
			t.Errorf("release.yml grants %v on %s by default, want read only", verb, scope)
		}
	}
	jobs := jobsOf(release)
	if got := slices.Sorted(maps.Keys(jobs)); !slices.Equal(got, []string{"e2e", "release"}) {
		t.Fatalf("release.yml jobs are %v, want exactly [e2e release]", got)
	}
	if uses, _ := jobs["e2e"]["uses"].(string); uses != "./.github/workflows/e2e.yml" {
		t.Errorf("release.yml job e2e uses %q, want ./.github/workflows/e2e.yml", uses)
	}
	if got := stringsOf(jobs["release"]["needs"]); !slices.Equal(got, []string{"e2e"}) {
		t.Errorf("release.yml job release needs %v, want [e2e]: nothing is published before the end-to-end passes", got)
	}
	jobPermissions, _ := jobs["release"]["permissions"].(map[string]any)
	for _, scope := range []string{"contents", "packages", "id-token"} {
		if verb, _ := jobPermissions[scope].(string); verb != "write" {
			t.Errorf("release.yml job release grants %s %v, want write", scope, jobPermissions[scope])
		}
	}
	if timeout, _ := jobs["release"]["timeout-minutes"].(float64); timeout <= 0 {
		t.Errorf("release.yml job release has timeout-minutes %v, want a positive timeout", jobs["release"]["timeout-minutes"])
	}
	guard, build := -1, -1
	for i, step := range stepsOf(jobs["release"]) {
		run, _ := step["run"].(string)
		if guard < 0 && strings.Contains(run, "gh release view") {
			guard = i
		}
		if build < 0 && strings.Contains(run, "make image-release") {
			build = i
		}
	}
	if guard < 0 {
		t.Error("release.yml job release has no step that runs gh release view: a published tag could be rebuilt and overwritten")
	}
	if build < 0 {
		t.Error("release.yml job release has no step that runs make image-release")
	}
	if guard >= 0 && build >= 0 && guard > build {
		t.Errorf("release.yml job release checks gh release view at step %d, after make image-release at step %d: a published tag must never be rebuilt", guard+1, build+1)
	}
}
