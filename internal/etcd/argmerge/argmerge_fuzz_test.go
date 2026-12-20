package argmerge

import (
	"slices"
	"strings"
	"testing"
)

func FuzzMerge(f *testing.F) {
	split := func(s string) []string { return strings.Split(s, "\x00") }
	f.Add("--name=a\x00--data-dir=/var/lib/etcd", "--name=b\x00--log-level=debug")
	f.Add("--name=a", "--name=b\x00--name=c")
	f.Add("", "--quota-backend-bytes=0")
	f.Add("--name=a\x00--listen-peer-urls=https://0.0.0.0:2380",
		"--listen-peer-urls=https://10.0.0.1:2380\x00--auto-compaction-retention=1")
	f.Add("--logger\x00zap", "stray\x00--x\x001\x00--logger\x00json")
	f.Fuzz(func(t *testing.T, operator, user string) {
		// The operator's arguments are flags with their values: a token of
		// them that starts no flag has no meaning, and the invariant below
		// is stated for flag arguments only.
		operatorArgs := flagArgs(split(operator))
		userArgs := split(user)
		merged := Merge(operatorArgs, userArgs)
		// The documented invariant: merging an already merged list over the
		// same operator arguments leaves it as it is.
		if again := Merge(operatorArgs, merged); !slices.Equal(merged, again) {
			t.Fatalf("Merge is not idempotent:\noperator=%q user=%q\nonce=%q\ntwice=%q",
				operatorArgs, userArgs, merged, again)
		}
		// Every token of the operator's own arguments survives: a user flag
		// may take the place of an operator flag of the same name, never
		// remove a name the operator set.
		for _, arg := range operatorArgs {
			if name, ok := flagName(arg); ok {
				if !hasFlag(merged, name) {
					t.Fatalf("operator flag %s is missing from %q", name, merged)
				}
			}
		}
	})
}

// flagArgs returns args without the tokens that start no flag.
func flagArgs(args []string) []string {
	kept := make([]string, 0, len(args))
	for _, group := range groupArgs(args) {
		if group.name != "" {
			kept = append(kept, group.tokens...)
		}
	}
	return kept
}

func hasFlag(args []string, name string) bool {
	for _, arg := range args {
		if flag, ok := flagName(arg); ok && flag == name {
			return true
		}
	}
	return false
}
