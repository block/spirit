#!/usr/bin/env bash
#
# Fail if any actions/checkout step can leave the job's token on disk.
#
# By default actions/checkout writes the job's token into .git/config, where
# any code the job runs afterward can read it, including every Go module the
# tests, linter and release build download. No workflow here runs git with
# credentials after checkout, so every checkout sets
# `persist-credentials: false`. This keeps a new workflow, or a new checkout
# in an existing one, from quietly bringing the default back.
set -euo pipefail

cd "$(dirname "$0")/.."

status=0
for f in .github/workflows/*.yml .github/workflows/*.yaml; do
	[ -e "$f" ] || continue
	# A step is the lines from its "- " item up to the next line indented no
	# deeper than that dash. A checkout step passes when it has the setting.
	if ! awk -v file="$f" '
		function indent(s) { match(s, /^ */); return RLENGTH }
		function finish() {
			if (in_step && is_checkout && !has_setting) {
				printf "%s:%d: actions/checkout without persist-credentials: false\n", file, step_line
				bad = 1
			}
			in_step = 0; is_checkout = 0; has_setting = 0
		}
		/^[[:space:]]*(#|$)/ { next }
		{
			i = indent($0)
			if (in_step && i <= dash) finish()
			if ($0 ~ /^ *- /) {
				finish()
				in_step = 1; dash = i; step_line = NR
			}
			if (in_step && $0 ~ /uses:[[:space:]]*actions\/checkout@/) is_checkout = 1
			if (in_step && $0 ~ /persist-credentials:[[:space:]]*false[[:space:]]*(#.*)?$/) has_setting = 1
		}
		END { finish(); exit bad }
	' "$f"; then
		status=1
	fi
done

if [ "$status" -ne 0 ]; then
	echo "Set persist-credentials: false on every actions/checkout step." >&2
fi
exit "$status"
