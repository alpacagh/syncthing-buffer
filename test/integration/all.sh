#!/usr/bin/env bash
# Runs several integration suites at once, each on its own ports, and reports
# how long each took. Every output line is prefixed with the seconds since the
# suite started; the full output of each suite is kept in its log file.
# Usage: test/integration/all.sh [SUITE...]   (default: the six regular suites)
# Run from the repo root after `bash build.sh`.
set -uo pipefail
cd "$(dirname "$0")/../.."
SUITES=${*:-smoke robust stuck direct multisink mirror}
OUT=$(mktemp -d)
i=0; start=$SECONDS
for s in $SUITES; do
  i=$((i + 1))
  ( t0=$SECONDS
    PORTS=$i bash "test/integration/$s.sh" 2>&1 |
      while IFS= read -r line; do printf '%4d  %s\n' $((SECONDS - t0)) "$line"; done > "$OUT/$s.log"
    echo "${PIPESTATUS[0]} $((SECONDS - t0))" > "$OUT/$s.rc" ) &
done
wait
fail=0
for s in $SUITES; do
  read -r rc took < "$OUT/$s.rc"
  if [ "$rc" = 0 ]; then r=PASS; else r=FAIL; fail=1; fi
  printf '%-10s %s  %4d s\n' "$s" "$r" "$took"
  [ "$rc" = 0 ] || grep -E 'FAIL|TIMEOUT' "$OUT/$s.log" | sed 's/^/           /'
done
echo "all: $((SECONDS - start)) s, logs in $OUT"
exit $fail
