#!/usr/bin/env bash
# Deletes on the source while the buffer still holds the file. Run from the repo
# root after `bash build.sh`. Checks 2 and 4 are expected to FAIL (test/integration/stuck.sh is the automated test): see
# docs/syncthing-experiments.md, E4.
set -euo pipefail
. test/integration/lib.sh
start_lab 100000000
peer C A; peer A C; peer C B; peer A B
share C B A; share A B C
start_buffer
wait_for 'linked C B && linked C A && linked A B'
has() { [ "$(stat -f %z "$LAB/A-data/$CAM/$1" 2>/dev/null)" = "$2" ]; }
info() { echo "   sink global: $(api A "/rest/db/file?folder=cam&file=$CAM/$1" | jq -c '{g:(.global|{deleted,version}),l:(.local|{deleted,version}),a:(.availability|length? // 0)}')"; echo "   buffer: $(bstat cachedFiles) cached, $(bstat pendingFiles) pending; sink needFiles $(api A '/rest/db/status?folder=cam' | jq .needFiles)"; }
echo "1. no source-sink link: deleted on the source while buffered"
cut C A; cut A B
add one.jpg 10000000; scan; soon "cached" 'cached one.jpg'
rm "$LAB/C-data/$CAM/one.jpg"; scan; sleep 5
join A B; soon "sink gets it" 'has one.jpg 10000000' 40; info one.jpg
echo "2. sink hears of the delete from the source before it reaches the buffer"
cut A B
add two.jpg 10000000; scan; soon "cached" 'cached two.jpg'
rm "$LAB/C-data/$CAM/two.jpg"; scan; sleep 5
join C A; wait_for 'linked C A'; sleep 8
join A B; soon "sink gets it" 'has two.jpg 10000000' 60; info two.jpg
echo "3. all linked; source deletes while the sink is downloading from the buffer"
cut C A
set_dev A B '{"maxRecvKbps":800}'; sleep 2
add three.mp4 30000000; scan; soon "cached" 'cached three.mp4'
sleep 5; rm "$LAB/C-data/$CAM/three.mp4"; scan; join C A; wait_for 'linked C A'
soon "sink gets it" 'has three.mp4 30000000' 90; info three.mp4
echo "4. phone away from sink again: does two.jpg arrive now?"
cut C A; sleep 5; apiw A POST '/rest/db/scan?folder=cam' ''
soon "sink gets two" 'has two.jpg 10000000' 60; info two.jpg
finish
