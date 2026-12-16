#!/usr/bin/env bash
# Fails unless the total statement coverage in the given profile is 100%.
# Prints every function below 100% to make gaps easy to find.
set -euo pipefail
profile=${1:-coverage.out}
report=$(go tool cover -func="$profile")
total=$(awk '/^total:/ {print $NF}' <<<"$report")
if [[ "$total" != "100.0%" ]]; then
  echo "coverage is $total, required 100.0%. Uncovered functions:"
  grep -v '100.0%$' <<<"$report"
  exit 1
fi
echo "coverage: $total"
