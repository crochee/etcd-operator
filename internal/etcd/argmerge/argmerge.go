// Package argmerge lays a user's etcd command-line arguments over the
// operator's own flags, and finds the flags of a command line that the
// operator owns. It is pure: no Kubernetes client, no clock.
package argmerge

import (
	"slices"
	"strings"
)

// group is one flag of a command line and the value token that follows it,
// when it has one: `-flag value`, `--flag value`, `-flag=value` and
// `--flag=value` are one group each, and a boolean flag written without a
// value is a group on its own. The name is normalised to two leading dashes,
// as etcd's stdlib flag parser reads -flag and --flag alike. A token
// starting no flag is a group with an empty name.
type group struct {
	name   string
	tokens []string
}

// startsFlagToken reports whether token begins a flag, one or two leading
// dashes alike: a lone "-" and "--" do not.
func startsFlagToken(token string) bool {
	return len(token) > 1 && token[0] == '-'
}

// flagName returns the normalised name of a flag token, and false when the
// token starts no flag. A lone "-" and "--" start no flag.
func flagName(token string) (string, bool) {
	if len(token) < 2 || token[0] != '-' || token == "--" {
		return "", false
	}
	name, _, _ := strings.Cut(token, "=")
	if strings.HasPrefix(name, "--") {
		return name, len(name) > 2
	}
	if len(name) < 2 {
		return "", false
	}
	return "-" + name, true
}

// groupArgs cuts a command line into its flag groups: a token starting one
// or two dashes starts a group, a following token that starts no flag is its
// value. The group name is normalised to two leading dashes.
func groupArgs(args []string) []group {
	groups := make([]group, 0, len(args))
	for i := 0; i < len(args); i++ {
		token := args[i]
		name, isFlag := flagName(token)
		if !isFlag {
			groups = append(groups, group{tokens: []string{token}})
			continue
		}
		_, _, hasValue := strings.Cut(token, "=")
		group := group{name: name, tokens: []string{token}}
		if !hasValue && i+1 < len(args) && !startsFlagToken(args[i+1]) {
			group.tokens = append(group.tokens, args[i+1])
			i++
		}
		groups = append(groups, group)
	}
	return groups
}

// Merge lays the user's etcd arguments over the operator's: the operator's
// flags keep their order and place, a user flag of the same name takes the
// place of the operator's last occurrence of that name (etcd reads the last
// one), the last of a repeated user name wins, and the user's other flags and
// stray tokens are appended in the user's order, each flag name once. Flag
// names match across one and two leading dashes. Merging is idempotent for
// operator arguments made of flags, which is what the operator writes:
// merging an already merged list over the same operator arguments leaves it
// as it is.
func Merge(operator, user []string) []string {
	userGroups := groupArgs(user)
	byName, lastUser := index(userGroups)
	ownGroups := groupArgs(operator)
	_, lastOwn := index(ownGroups)
	merged := make([]string, 0, len(operator)+len(user))
	for i, own := range ownGroups {
		// etcd reads the last occurrence of a flag, so the user's value
		// takes the place of the operator's last occurrence and the earlier
		// ones stay as the operator wrote them: merging the result again
		// finds the same groups.
		if replacement, ok := byName[own.name]; ok && lastOwn[own.name] == i {
			own = replacement
		}
		merged = append(merged, own.tokens...)
	}
	for i, group := range userGroups {
		if group.name == "" {
			merged = append(merged, group.tokens...)
			continue
		}
		if _, isOwn := lastOwn[group.name]; isOwn || lastUser[group.name] != i {
			continue
		}
		merged = append(merged, group.tokens...)
	}
	return merged
}

// index returns the last group of every flag name and the position it sits
// at; a token that starts no flag is not a flag and is not indexed.
func index(groups []group) (map[string]group, map[string]int) {
	byName := make(map[string]group, len(groups))
	last := make(map[string]int, len(groups))
	for i, group := range groups {
		if group.name != "" {
			byName[group.name] = group
			last[group.name] = i
		}
	}
	return byName, last
}

// FirstProtected returns the first flag of args that protected lists as one
// the operator owns. A command line the operator already overlaid carries the
// operator's own protected flags; those are not the user's and are allowed,
// so the overlay stays idempotent.
func FirstProtected(operator, args, protected []string) (string, bool) {
	own := map[string]group{}
	for _, group := range groupArgs(operator) {
		if slices.Contains(protected, group.name) {
			own[group.name] = group
		}
	}
	alreadyMerged := slices.Equal(Merge(operator, args), args)
	for _, group := range groupArgs(args) {
		if !slices.Contains(protected, group.name) {
			continue
		}
		if alreadyMerged && slices.Equal(group.tokens, own[group.name].tokens) {
			continue
		}
		return group.name, true
	}
	return "", false
}
