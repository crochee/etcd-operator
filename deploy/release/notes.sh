#!/usr/bin/env bash
# Print the body of the section of a CHANGELOG.md that a tag names, for the
# notes of its GitHub Release.
#
# usage: notes.sh <tag> [file]
#
# The section runs from the heading `## <tag>` or `## [<tag>] ...` to the next
# `## ` heading or the end of the file, without the heading and without blank
# lines at either end. A tag without a section fails the release: nothing is
# released without its notes.
set -euo pipefail

if (( $# < 1 || $# > 2 )); then
  echo "usage: notes.sh <tag> [file]" >&2
  exit 2
fi
tag=$1
root=$(cd "$(dirname "$0")/../.." && pwd)
file=${2:-$root/CHANGELOG.md}

awk -v tag="$tag" '
  /^## / {
    heading = substr($0, 4)
    if (substr(heading, 1, 1) == "[") {
      end = index(heading, "]")
      heading = substr(heading, 2, end - 2) substr(heading, end + 1)
    }
    sub(/ .*/, "", heading)
    in_section = heading == tag
    found = found || in_section
    next
  }
  in_section {
    if ($0 == "") { pending++; next }
    while (printed && pending > 0) { print ""; pending-- }
    pending = 0
    printed = 1
    print
  }
  END {
    if (!found) {
      print "notes.sh: no section for " tag " in " FILENAME > "/dev/stderr"
      exit 1
    }
  }
' "$file"
