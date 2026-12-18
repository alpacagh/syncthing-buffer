#!/usr/bin/env bash
# A sink that mirrors the source's deletes (Ignore Delete off): with a direct
# link to the source, and through the buffer alone ("pass source deletes on").
# Needs: syncthing (v2.x), jq, curl; run from the repo root after `bash build.sh`.
set -euo pipefail
. "$(dirname "$0")/lib.sh"
export STBUFFER_STUCK_AFTER=8s # instead of 10 minutes
sink_has() { [ -e "$LAB/A-data/$CAM/$1" ]; }
del()      { rm "$LAB/C-data/$CAM/$1"; scan; }
announced() { api A "/rest/db/file?folder=cam&file=$CAM/$1" | jq "[.availability[]?|select(.id==\"$(id B)\")]|length"; }
start_lab 50000000
peer C A; peer A C; peer C B; peer A B
share C B A; share A B C
apiw A PATCH /rest/config/folders/cam '{"ignoreDelete":false}'
start_buffer
wait_for 'linked C B && linked C A && linked A B'

echo "1. direct link: deletes reach the sink, evictions do not"
cut C A # so that the files take the way through the buffer
add one.jpg 10000000; add two.jpg 10000000; scan
soon "files arrive through the buffer" 'on_archive one.jpg && on_archive two.jpg'
soon "buffer drops them" idle
sleep 8
ok "sink keeps them" 'on_archive one.jpg && on_archive two.jpg'
del one.jpg; sleep 8
ok "without the link the sink does not hear of a delete" 'sink_has one.jpg'
join C A
soon "with it, the sink deletes the file" '! sink_has one.jpg'
ok "and keeps the other" 'on_archive two.jpg'

echo "2. direct link: deleted while still in the buffer"
cut C A; cut A B
add early.jpg 10000000; scan
soon "buffer holds it" 'cached early.jpg'
del early.jpg; wait_for "knows_deleted C early.jpg"
join C A; wait_for "knows_deleted A early.jpg"
join A B
soon "buffer drops it" idle 90
ok "sink does not get it back" '! sink_has early.jpg'

echo "3. direct link: deleted, then created again"
del two.jpg
soon "sink deletes it" '! sink_has two.jpg'
add two.jpg 5000000; scan
soon "the new one arrives" 'on_archive two.jpg'
soon "buffer is empty" idle

echo "4. no direct link, deletes passed on by the buffer"
cut C A
curl -sf "http://127.0.0.1:$(port B)/rest/config" | jq '.folders[0].propagateDeletes=true' |
  curl -sf -X PUT -H 'X-Stbuffer: 1' --data-binary @- "http://127.0.0.1:$(port B)/rest/config" >/dev/null
sleep 3; wait_for 'linked C B && linked A B'
add three.jpg 10000000; scan
soon "file arrives" 'on_archive three.jpg'
soon "buffer is empty" idle
ok "nothing else was deleted" 'on_archive two.jpg'
del three.jpg
soon "sink deletes it" '! sink_has three.jpg'
del two.jpg
soon "also one delivered before" '! sink_has two.jpg'

echo "5. overall"
ok "sink is in sync with the source" '[ "$(ls "$LAB/C-data/$CAM")" = "$(ls "$LAB/A-data/$CAM")" ]'
join C A; wait_for 'linked C A'; sleep 5
ok "source sees the sink as complete" '[ "$(api C "/rest/db/completion?folder=cam&device=$(id A)" | jq .completion)" = 100 ]'
finish
