#!/usr/bin/env bash
# Files that the source deletes while the buffer still holds them. If the sink
# hears of the delete first, it never takes the file: such stuck files are
# dropped, or kept in a subdirectory if the share is set to.
# Needs: syncthing (v2.x), jq, curl; run from the repo root after `bash build.sh`.
set -euo pipefail
. "$(dirname "$0")/lib.sh"
export STBUFFER_STUCK_AFTER=8s # instead of 10 minutes
STUCK=$LAB/spool/stuck/$CAM
keep() { # keep true|false
  curl -sf "http://127.0.0.1:$(port B)/rest/config" | jq ".folders[0].keepStuck=$1" |
    curl -sf -X PUT -H 'X-Stbuffer: 1' --data-binary @- "http://127.0.0.1:$(port B)/rest/config" >/dev/null
  sleep 3; wait_for 'linked C B'
}
# strand NAME: the buffer holds the file, and the sink knows it as deleted.
strand() {
  cut C A; cut A B
  add "$1" 10000000; command cp "$LAB/C-data/$CAM/$1" "$LAB/orig"; scan
  soon "buffer holds $1" "cached $1"
  rm "$LAB/C-data/$CAM/$1"; scan; wait_for "knows_deleted C $1"
  join C A; wait_for "knows_deleted A $1"
}
start_lab 50000000
peer C A; peer A C; peer C B; peer A B
share C B A; share A B C
start_buffer
wait_for 'linked C B && linked C A && linked A B'

echo "1. by default a stuck file is dropped"
strand drop.jpg
sleep 12
ok "not while the sink is offline" '[ "$(bstat cachedFiles)" = 1 ]'
join A B
soon "dropped once the sink has been quiet for a while" 'idle && [ "$(bstat stuckDropped)" = 1 ]' 90
ok "nothing kept" '[ ! -e "$LAB/spool/stuck" ]'

echo "2. with 'keep stuck files' it is moved to the subdirectory"
keep true
strand keep.jpg
join A B
soon "moved under its own name" 'cmp -s "$LAB/orig" "$STUCK/keep.jpg"' 90
ok "noted in the log" '[ "$(grep -c "T.*	$CAM/keep.jpg$" "$LAB/spool/stuck/stuck.log")" = 1 ]'
soon "does not count for the quota" '[ "$(bstat usedBytes)" = 0 ] && [ "$(bstat cachedFiles)" = 0 ]' 10
soon "shown in the status" '[ "$(bstat stuckFiles)" = 1 ] && [ "$(bstat stuckBytes)" = 10000000 ]' 40
ok "sink does not have it" '[ ! -e "$LAB/A-data/$CAM/keep.jpg" ]'

echo "3. a file that the sink still takes is delivered, not stuck"
cut C A; cut A B
add normal.jpg 10000000; command cp "$LAB/C-data/$CAM/normal.jpg" "$LAB/orig"; scan
soon "buffer holds it" 'cached normal.jpg'
rm "$LAB/C-data/$CAM/normal.jpg"; scan; wait_for "knows_deleted C normal.jpg"
join A B
soon "delivered although deleted on the source" 'cmp -s "$LAB/orig" "$LAB/A-data/$CAM/normal.jpg"'
soon "buffer dropped its copy" '[ "$(bstat cachedFiles)" = 0 ]'

echo "4. a slow download is not mistaken for a stuck file"
set_dev A B '{"maxRecvKbps":400}'; sleep 2
add slow.mp4 8000000; command cp "$LAB/C-data/$CAM/slow.mp4" "$LAB/orig"; scan
soon "buffer holds it" 'cached slow.mp4'
sleep 3; rm "$LAB/C-data/$CAM/slow.mp4"; scan
soon "delivered" 'cmp -s "$LAB/orig" "$LAB/A-data/$CAM/slow.mp4"' 120
ok "only the one file was kept" '[ "$(ls "$STUCK")" = keep.jpg ]'

echo "5. the sink hears of the delete while it is connected to the buffer"
# Slow enough that the delete of the third comes before its turn. Whether the
# sink has begun with the others by then is up to timing.
apiw A PATCH /rest/config/folders/cam '{"pullerMaxPendingKiB":1024,"copiers":1,"order":"alphabetic"}'
set_dev A B '{"maxRecvKbps":1000}'; sleep 3
add q1.mp4 10000000; add q2.mp4 5000000; add q3.jpg 5000000
command cp "$LAB/C-data/$CAM/q3.jpg" "$LAB/orig"; scan
soon "buffer holds them" 'cached q1.mp4 && cached q2.mp4 && cached q3.jpg'
rm "$LAB/C-data/$CAM/"q?.*; scan; join C A
soon "it is kept as stuck after asking the sink again" 'cmp -s "$LAB/orig" "$STUCK/q3.jpg"' 150
ok "asked once" '[ "$(grep -c "reconnecting to ask" "$LAB/B.log")" = 1 ]'
set_dev A B '{"maxRecvKbps":0}'

echo "6. overall"
stop_buffer; start_buffer; sleep 3
ok "kept file survives a restart" '[ -e "$STUCK/keep.jpg" ]'
ok "sink applied no deletes" '[ "$(archive_deletes)" = 0 ]'
finish
