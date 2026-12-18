#!/usr/bin/env bash
# Several sinks: source (C), stbuffer (B) and two sinks (A, D).
# Expected: the buffer never fetches or keeps a file that at least one sink has;
# the other sinks get it from that sink, if the sinks are linked.
# That is the default ("any"); CONFIRM=1 runs the same cases with "1", which
# must behave the same. The "all" cases at the end check the opposite setting.
# Needs: syncthing (v2.x), jq, curl; run from the repo root after `bash build.sh`.
set -euo pipefail
SINKS="A D"
. "$(dirname "$0")/lib.sh"
CONFIRM=${CONFIRM:-}
start_lab 50000000
# set_confirm VALUE: change the option through the web API, as the UI does
set_confirm() {
  curl -s "http://127.0.0.1:$(port B)/rest/config" | jq ".folders[0].confirm=\"$1\"" > "$LAB/cfg.json"
  curl -sf -X PUT -H 'X-Stbuffer: 1' "http://127.0.0.1:$(port B)/rest/config" -d @"$LAB/cfg.json" >/dev/null
  sleep 2
}
confirm_is() { [ "$(curl -s "http://127.0.0.1:$(port B)/rest/config" | jq -r '.folders[0].confirm')" = "$1" ]; }
peer C B; peer C D; peer D C; peer A B; peer D B; peer A D; peer D A
share C B D; share A B D; share D B A C
start_buffer
sleep 1; [ -z "$CONFIRM" ] || set_confirm "$CONFIRM"
echo "0. option is ${CONFIRM:-any (default)}"
ok "saved as such" 'confirm_is any' # "1" is saved as "any"
wait_for 'linked C B && linked C D && linked A B && linked D B && linked A D'
cut C D; cut A D   # at first neither the source nor the other sink can help D

echo "1. one sink is offline: the other one is enough"
cut D B
add one.jpg 10000000; scan
soon "A gets the file from the buffer" 'on_sink A one.jpg'
soon "buffer drops it although D does not have it" idle
ok "D really does not have it" '! on_sink D one.jpg'
served=$(bstat servedBytes); n=$(grep -c 'msg=fetching .*one.jpg' "$LAB/B.log")
join D B; wait_for 'linked D B'; sleep 8
ok "D comes back: buffer does not fetch the file again" '[ "$(grep -c "msg=fetching .*one.jpg" "$LAB/B.log")" = "$n" ] && spool_empty'
join A D
soon "D gets it from A once the sinks are linked" 'on_sink D one.jpg'
ok "not from the buffer" '[ "$(bstat servedBytes)" = "$served" ]'

echo "2. one sink got the file directly before the buffer knew about it"
cut C B; cut A D; cut A B; join C D; wait_for 'linked C D'
add direct.jpg 10000000; scan
soon "D got the file directly" 'on_sink D direct.jpg'
cut C D; join A B; wait_for 'linked A B'
join C B; wait_for 'linked C B'; sleep 8
ok "A does not have it" '! on_sink A direct.jpg'
ok "buffer does not fetch it" '! fetched direct.jpg'
ok "buffer has no backlog" idle

echo "3. buffer holds a copy, one sink gets the file directly"
cut A B; cut D B; join C D; wait_for 'linked C D'; set_dev C D '{"paused":true}'
add held.jpg 10000000; scan
soon "buffer holds the file" 'cached held.jpg && [ "$(bstat cachedFiles)" = 1 ]'
join C D
soon "D got the file directly" 'on_sink D held.jpg'
ok "buffer keeps its copy until a sink reports the file" '[ "$(bstat cachedFiles)" = 1 ]'
join D B
soon "buffer drops its copy although A is offline" 'idle && [ "$(bstat usedBytes)" = 0 ]'

echo "4. one sink gets the file directly while the buffer is fetching it"
set_dev C B '{"maxSendKbps":1000}'; sleep 2
add race.mp4 40000000; scan
soon "D got the file directly" 'on_sink D race.mp4'
ok "buffer had started on it" 'fetched race.mp4'
soon "buffer stopped and freed the space" idle 10
ok "buffer did not download it to the end" '! cached race.mp4'
set_dev C B '{"maxSendKbps":0}'

echo "5. the fast sink finishes while the slow one is still reading from the buffer"
cut C D; join A B; join A D; wait_for 'linked A B && linked A D && linked D B'
soon "sinks are level first" 'on_sink A race.mp4 && on_sink A held.jpg && on_sink A direct.jpg'
set_dev D B '{"maxRecvKbps":500}'; sleep 2
add both.mp4 10000000; scan
soon "A has the file" 'on_sink A both.mp4'
soon "buffer drops it" idle 15
soon "D still ends up with a complete copy" 'on_sink D both.mp4'
set_dev D B '{"maxRecvKbps":0}'

echo "6. option 'all': every sink must have it (sinks not linked to each other)"
set_confirm all; ok "saved as such" 'confirm_is all'
cut A D; cut D B; wait_for 'linked C B && linked A B'
add all.jpg 10000000; scan
soon "A gets the file" 'on_sink A all.jpg'
sleep 5
ok "buffer keeps it for D, which is offline" '[ "$(bstat cachedFiles)" = 1 ]'
join D B
soon "D gets it from the buffer" 'on_sink D all.jpg'
soon "buffer drops it" idle

echo "7. 'all': D got a file directly, A still needs it"
cut C B; cut A B; join C D; wait_for 'linked C D'
add alldirect.jpg 10000000; scan
soon "D got the file directly" 'on_sink D alldirect.jpg'
cut C D; join C B; wait_for 'linked C B && linked D B'
soon "buffer fetches it for A" 'cached alldirect.jpg'
served=$(bstat servedBytes)
join A B
soon "A gets it from the buffer" 'on_sink A alldirect.jpg'
soon "buffer drops it" idle
ok "it was sent once, to A only" '[ $(($(bstat servedBytes) - served)) = 10000000 ]'

echo "8. 'all': D gets a file directly during the fetch"
cut A B; join C D; wait_for 'linked C D'; set_dev C B '{"maxSendKbps":2000}'; sleep 2
add allrace.mp4 20000000; scan
soon "D got the file directly" 'on_sink D allrace.mp4'
ok "buffer is still fetching" 'fetched allrace.mp4 && ! cached allrace.mp4'
soon "buffer finishes the fetch, A still needs it" 'cached allrace.mp4'
ok "buffer keeps it" '[ "$(bstat cachedFiles)" = 1 ]'
set_dev C B '{"maxSendKbps":0}'

echo "9. 'all' -> '1' while files are held: space is freed, the rest moves on"
add fill1.mp4 20000000; add fill2.mp4 20000000; scan
soon "D has both files" 'on_sink D fill1.mp4 && on_sink D fill2.mp4'
soon "spool is full, one file has to wait for A" '[ "$(bstat cachedFiles)" = 2 ] && [ "$(bstat pendingFiles)" = 1 ]'
sleep 5; ok "still waiting, quota respected" '[ "$(bstat pendingFiles)" = 1 ] && [ "$(bstat usedBytes)" -le 50000000 ]'
set_confirm 1
soon "with '1' everything is delivered, A still offline" '! linked A B && idle'
n=$(grep -c 'msg=cached' "$LAB/B.log")
join A B; wait_for 'linked A B'; sleep 8
ok "buffer does not fetch them for A" '[ "$(grep -c "msg=cached" "$LAB/B.log")" = "$n" ]'

echo "10. '1' -> 'all': what A misses is fetched again and delivered"
set_confirm all
soon "A gets all files through the buffer" 'on_sink A allrace.mp4 && on_sink A fill1.mp4 && on_sink A fill2.mp4' 90
soon "buffer drops them" idle

echo "11. overall"
# allrace and fill* are fetched again on purpose in step 10
ok "no other file was fetched to the end twice" '[ -z "$(grep -o "msg=cached .*file=[^ ]*" "$LAB/B.log" | grep -vE "allrace|fill" | sort | uniq -d)" ]'
for n in A D; do ok "sink $n applied no deletes" "[ \"\$(api $n '/rest/events?since=0&timeout=1&events=ItemFinished' | jq '[.[]|select(.data.action==\"delete\")]|length')\" = 0 ]"; done
finish
