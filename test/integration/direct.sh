#!/usr/bin/env bash
# Direct-link test: source (C, the phone), stbuffer (B) and sink (A, the archive) are all
# linked to each other, so a file can reach the archive by either path.
# Links are cut by pausing the device on the stock side; the winner of a race
# is chosen with per-device rate limits. Runs every case, then reports.
# Needs: syncthing (v2.x), jq, curl; run from the repo root after `bash build.sh`.
set -euo pipefail
. "$(dirname "$0")/lib.sh"
all_linked() { linked C B && linked C A && linked A B; }

start_lab 50000000
peer C A; peer A C; peer C B; peer A B
share C B A; share A B C
start_buffer
wait_for all_linked

echo "1. phone away from the buffer: files go directly, the buffer link carries nothing"
cut C B
served=$(bstat servedBytes)
add away.jpg 10000000; scan
soon "archive got the file directly" 'on_archive away.jpg'
sleep 3
ok "archive-buffer link carried no file data" '[ "$(bstat servedBytes)" = "$served" ]'
ok "buffer holds nothing" spool_empty
echo "   phone is back: the buffer sees the file for the first time"
join C B; wait_for 'linked C B'; sleep 8
ok "buffer did not fetch it" '! fetched away.jpg'
ok "buffer has no backlog" idle

echo "2. buffer was off during direct delivery, then hears from the phone first"
stop_buffer
add off.jpg 10000000; scan
soon "archive got the file directly" 'on_archive off.jpg'
set_dev A B '{"paused":true}'
start_buffer
wait_for 'linked C B'; sleep 5
join A B; wait_for 'linked A B'; sleep 8
ok "buffer did not fetch it" '! fetched off.jpg'
ok "buffer has no backlog" idle

echo "3. archive gets the file directly while the buffer is still downloading it"
set_dev C B '{"maxSendKbps":1000}'; sleep 2
add race.mp4 40000000; scan
soon "archive got the file directly" 'on_archive race.mp4'
ok "buffer had started on it" 'fetched race.mp4'
soon "buffer stopped and freed the space" idle 10
ok "buffer did not download it to the end" '! cached race.mp4'
set_dev C B '{"maxSendKbps":0}'

echo "4. buffer holds a copy, the archive gets the file directly"
cut C A; cut A B
served=$(bstat servedBytes)
add held.jpg 20000000; scan
soon "buffer holds the file" '[ "$(bstat cachedFiles)" = 1 ]'
join C A
soon "archive got the file directly" 'on_archive held.jpg'
ok "buffer keeps its copy until it hears from the archive" '[ "$(bstat cachedFiles)" = 1 ]'
join A B
soon "buffer dropped its copy and freed the quota" 'idle && [ "$(bstat usedBytes)" = 0 ]'
ok "archive did not download it again" '[ "$(bstat servedBytes)" = "$served" ]'
ok "archive still has the file" 'on_archive held.jpg'

echo "5. file larger than the buffer quota"
wait_for all_linked
cut C A
add big.mp4 60000000; scan
soon "buffer reports it as too large" '[ "$(bstat tooLarge)" = 1 ]'
join C A
soon "archive got it directly" 'on_archive big.mp4'
soon "buffer no longer reports it" '[ "$(bstat tooLarge)" = 0 ]' 15

echo "6. delete on the phone, heard directly by the archive"
wait_for all_linked
rm "$LAB/C-data/$CAM/away.jpg"; scan; sleep 8
ok "archive kept the file" 'test -f "$LAB/A-data/$CAM/away.jpg"'
ok "phone sees the archive as incomplete (expected)" '[ "$(api C "/rest/db/completion?folder=cam&device=$(id A)" | jq .needDeletes)" -gt 0 ]'
cut C A
add after.jpg 10000000; scan
soon "a later file arrives through the buffer" 'on_archive after.jpg'
ok "it did go through the buffer" 'cached after.jpg'
soon "and is confirmed and evicted" idle

echo "7. phone leaves while the buffer still holds files"
set_dev A B '{"maxRecvKbps":1500}'; sleep 2
add left1.mp4 20000000; add left2.mp4 20000000; scan
soon "buffer holds both files" '[ "$(bstat cachedFiles)" = 2 ]'
cut C B
ok "archive does not have them yet" '! on_archive left1.mp4 || ! on_archive left2.mp4'
soon "archive finishes them from the buffer" 'on_archive left1.mp4 && on_archive left2.mp4' 90
soon "spool is empty" idle

echo "8. archive offline when the phone comes home"
set_dev A B '{"maxRecvKbps":0}'
cut A B
add noarch.jpg 10000000; scan
join C B; wait_for 'linked C B'
soon "buffer still takes the file (after a short wait for the archive)" 'cached noarch.jpg' 45
join A B
soon "archive gets it once online" 'on_archive noarch.jpg'
soon "spool is empty" idle

echo "9. slow uplink must not slow down the phone"
wait_for 'linked A B'
set_dev A B '{"maxRecvKbps":500}'; sleep 2; served=$(bstat servedBytes)
add slow.mp4 25000000; scan
soon "archive started on a big file" '[ "$(bstat servedBytes)" -gt "$served" ]'
for i in 1 2 3 4 5; do add quick$i.jpg 2000000; done; scan
soon "buffer takes 5 photos meanwhile" 'cached quick5.jpg' 12
set_dev A B '{"maxRecvKbps":0}'
soon "archive gets everything" 'on_archive slow.mp4 && on_archive quick5.jpg'
soon "spool is empty" idle

echo "10. overall"
ok "no file was fetched twice" '[ -z "$(grep -o "msg=cached .*file=[^ ]*" "$LAB/B.log" | sort | uniq -d)" ]'
ok "archive applied no deletes" '[ "$(archive_deletes)" = 0 ]'
finish
