#!/usr/bin/env bash
# Experiment E4 in docs/syncthing-experiments.md: does a sink still get a file
# that the source deletes while it is in the buffer? It checks that Syncthing
# behaves as described there, for example after a new version of it. What
# stbuffer does with such files is tested by test/integration/stuck.sh.
# Needs: syncthing (v2.x), jq, curl; run from the repo root after `bash build.sh`.
# Takes about 3 minutes.
set -euo pipefail
. "$(dirname "$0")/../integration/lib.sh"
start_lab 100000000
peer C A; peer A C; peer C B; peer A B
share C B A; share A B C
start_buffer
wait_for 'linked C B && linked C A && linked A B'
sink_has()     { cmp -s "$LAB/original-$1" "$LAB/A-data/$CAM/$1"; }
take_photo()   { add "$1" "$2"; command cp "$LAB/C-data/$CAM/$1" "$LAB/original-$1"; scan; }
delete_photo() { rm "$LAB/C-data/$CAM/$1"; scan; }

echo "1. the sink is not linked to the source"
cut C A; cut A B
take_photo one.jpg 10000000
soon "buffer has the file" 'cached one.jpg'
delete_photo one.jpg; sleep 5
join A B
soon "sink gets it" 'sink_has one.jpg'

echo "2. the sink hears of the delete from the source, then connects to the buffer"
cut A B
take_photo two.jpg 10000000
soon "buffer has the file" 'cached two.jpg'
delete_photo two.jpg; sleep 5
join C A; wait_for 'linked C A'; sleep 8
join A B; wait_for 'linked A B'; sleep 45
ok "sink does not get it" '! sink_has two.jpg && [ "$(bstat cachedFiles)" = 1 ]'
cut C A; sleep 30
ok "also not after the source has disconnected" '! sink_has two.jpg'

echo "3. the sink hears of the delete while downloading from the buffer"
set_dev A B '{"maxRecvKbps":800}'; sleep 2
take_photo three.mp4 30000000
soon "buffer has the file" 'cached three.mp4'
sleep 5; delete_photo three.mp4
join C A; wait_for 'linked C A'
soon "sink gets it" 'sink_has three.mp4' 90
finish
