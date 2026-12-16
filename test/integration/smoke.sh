#!/usr/bin/env bash
# End-to-end smoke test: stock Syncthing phone (C) -> stbuffer (B) -> stock archive (A).
# Needs: syncthing (v2.x), jq, curl; run from the repo root after `bash build.sh`.
set -euo pipefail
. "$(dirname "$0")/lib.sh"
start_lab 50000000
peer C B; peer A B
share C B; share A B
for i in 1 2 3 4 5 6; do add IMG_000$i.jpg 20000000; done
scan
start_buffer

echo "1. all files reach the archive through a 50 MB spool"
wait_for '[ "$(api A "/rest/db/status?folder=cam" | jq ".localFiles")" = 6 ] && [ "$(api A "/rest/db/status?folder=cam" | jq ".needFiles")" = 0 ]'
for i in 1 2 3 4 5 6; do on_archive IMG_000$i.jpg; done
echo "2. spool empties after confirmation"
wait_for spool_empty
echo "3. delete on phone keeps the file on the archive"
rm "$LAB/C-data/$CAM/IMG_0001.jpg"; scan; sleep 10
test -f "$LAB/A-data/$CAM/IMG_0001.jpg"
[ "$(archive_deletes)" = 0 ] || { echo "archive applied deletes"; exit 1; }
echo "PASS"
