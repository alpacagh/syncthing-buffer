#!/usr/bin/env bash
# The buffer joins a large folder that the sink already has (files reached it
# directly). It must work through both indexes without fetching any of that,
# then buffer new files as usual.
# Needs: syncthing (v2.x), jq, curl. Run via `bash build.sh large`.
# FILES=20000 by default.
set -euo pipefail
cd "$(dirname "$0")/../.."
. test/integration/lib.sh
FILES=${FILES:-20000}
start_lab 50000000
peer C A; peer A C; share C A; share A C
echo "creating $FILES files and syncing them directly, source to sink"
python3 -I - "$LAB/C-data/$CAM" "$FILES" <<'PY'
import os, sys
for i in range(int(sys.argv[2])):
    with open(f"{sys.argv[1]}/IMG_{i:06d}.jpg", "wb") as f: f.write(os.urandom(600))
PY
scan
synced() { [ "$(api A '/rest/db/status?folder=cam' | jq '.localFiles')" = "$FILES" ] && [ "$(api A '/rest/db/status?folder=cam' | jq -r .state)" = idle ]; }
try_for 900 synced || { echo "TIMEOUT: direct sync"; exit 1; }
cut C A

for n in C A; do peer $n B; apiw $n PATCH /rest/config/folders/cam "{\"devices\":[{\"deviceID\":\"$(id C)\"},{\"deviceID\":\"$(id A)\"},{\"deviceID\":\"$(id B)\"}]}"; done
add new1.jpg 3000000; scan
cpu() { ps -o time= -p "$BPID" | tr -d ' '; }
echo "1. the buffer joins"
SECONDS=0; start_buffer
wait_for 'linked C B && linked A B'
soon "all files counted as delivered" '[ "$(bstat delivered)" -ge '"$FILES"' ]' 900
echo "        after $SECONDS s, $(cpu) CPU, database $(($(stat -f %z "$LAB/B/state.db" 2>/dev/null || stat -c %s "$LAB/B/state.db") >> 20)) MB"
soon "the new file arrives" 'on_sink A new1.jpg'
soon "buffer is empty again" idle
ok "nothing else was fetched" '[ "$(grep -c msg=fetching "$LAB/B.log")" = 1 ]'

echo "2. quiet again"
sleep 3; a=$(cpu); sleep 10; echo "        CPU time before and after 10 s: $a, $(cpu)"
add new2.jpg 3000000; scan
soon "another new file arrives" 'on_sink A new2.jpg'
soon "buffer is empty again" idle

echo "3. killed while the indexes arrive"
kill -9 "$BPID"; wait "$BPID" 2>/dev/null || true
rm "$LAB/B/state.db"   # start from nothing, in this throwaway lab
start_buffer; try_for 60 '[ "$(bstat delivered)" -gt 0 ] 2>/dev/null' || true
kill -9 "$BPID"; wait "$BPID" 2>/dev/null || true
start_buffer
soon "all files counted as delivered" '[ "$(bstat delivered)" -ge '"$((FILES + 2))"' ]' 900
add new3.jpg 3000000; scan
soon "a new file arrives" 'on_sink A new3.jpg'
soon "buffer is empty again" idle
ok "none of the old files was fetched" '! grep -q "msg=fetching .*IMG_" "$LAB/B.log"'
ok "sink applied no deletes" '[ "$(archive_deletes)" = 0 ]'
finish
