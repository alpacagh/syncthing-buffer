#!/usr/bin/env bash
# Things that go wrong: a file that cannot be read on the source, buffered files
# that vanish from the spool, and a sink that stops sharing the folder. Also
# checks that full indexes are sent rarely, and never to the source.
# Needs: syncthing (v2.x), jq, curl; run from the repo root after `bash build.sh`.
set -euo pipefail
. "$(dirname "$0")/lib.sh"
replaced() { grep -c 'msg="replacing index"' "$LAB/B.log" || true; }
spool_files() { ls "$LAB/spool" | wc -l; }
start_lab 100000000
peer C B; peer A B
share C B; share A B
start_buffer
wait_for 'linked C B && linked A B'

echo "1. a file that the source cannot read does not hold up the others"
add bad.jpg 3000000; touch -t 202001010000 "$LAB/C-data/$CAM/bad.jpg" # the oldest, so it goes first
add good1.jpg 3000000; add good2.jpg 3000000
cut C B; scan; chmod 000 "$LAB/C-data/$CAM/bad.jpg"; join C B
soon "the others arrive" 'on_archive good1.jpg && on_archive good2.jpg'
ok "the bad one was tried before any other file arrived" 'sed "/msg=cached/q" "$LAB/B.log" | grep -q "msg=fetching .*bad.jpg"'
ok "the status shows it as failing" '[ "$(bstat failingFiles)" = 1 ] && bstat failingError | grep -q bad.jpg'
ok "it was not tried over and over" '[ "$(grep -c "msg=fetching .*bad.jpg" "$LAB/B.log")" -le 2 ]'
chmod 644 "$LAB/C-data/$CAM/bad.jpg"
soon "it arrives once it can be read" 'on_archive bad.jpg' 150
soon "nothing is failing any more" 'idle && [ "$(bstat failingFiles)" = 0 ]'

echo "2. full indexes: rarely, and not to the source"
set_dev A B '{"maxRecvKbps":3000}'; sleep 15 # a full index still due from step 1 goes first
n=$(replaced)
for i in 1 2 3 4 5 6 7 8; do add many$i.jpg 5000000; done; scan
soon "all files arrive" 'on_archive many1.jpg && on_archive many8.jpg && on_archive many4.jpg' 120
ok "no full index while the sink was busy ($(($(replaced) - n)) sent)" '[ "$(replaced)" = "$n" ]'
soon "one when it is idle again" '[ "$(replaced)" = $((n + 1)) ]' 70
sleep 3
ok "the sink then no longer sees the buffer as having a file" '[ "$(api A "/rest/db/file?folder=cam&file=$CAM/many1.jpg" | jq ".availability|length")" = 0 ]'
ok "never to the source" '! grep "replacing index" "$LAB/B.log" | grep -q "device=$(id C | head -c 7)"'
set_dev A B '{"maxRecvKbps":0}'

echo "3. buffered files vanish while stbuffer is stopped"
cut A B
for f in lost short fine gone; do add $f.jpg 5000000; done; scan
soon "buffer holds four files" '[ "$(bstat cachedFiles)" = 4 ]'
cut C B; stop_buffer
cp -R "$LAB/spool" "$LAB/spool.copy"
rm "$LAB/C-data/$CAM/gone.jpg"; scan
set -- $(for f in "$LAB"/spool/*; do echo "$f"; done)
rm "$1"; : > "$2"
start_buffer
soon "they are noticed at startup" '[ "$(bstat cachedFiles)" = 2 ]' 10
join C B; join A B
soon "all files that still exist arrive, fetched again if needed" 'on_archive lost.jpg && on_archive short.jpg && on_archive fine.jpg' 90

echo "4. buffered files vanish while stbuffer is running"
cut A B
add running.jpg 5000000; scan
soon "buffer holds it" 'cached running.jpg'
rm "$LAB"/spool/*
join A B
soon "it is fetched again and arrives" 'on_archive running.jpg' 90

echo "5. the spool's disk is not mounted"
cut A B
add disk.jpg 5000000; scan
soon "buffer holds it" 'cached disk.jpg'
stop_buffer; mv "$LAB/spool" "$LAB/spool.disk"; mkdir "$LAB/spool"
start_buffer; sleep 3
ok "the share does not start, and says why" 'bstat lastError | grep -q "Is its disk mounted"'
stop_buffer; rmdir "$LAB/spool"; mv "$LAB/spool.disk" "$LAB/spool"
start_buffer; sleep 3
ok "the file is still there afterwards" 'ls "$LAB/spool" | grep -q . && [ "$(bstat cachedFiles)" -ge 1 ]'
join A B
soon "and arrives" 'on_archive disk.jpg' 60

echo "6. the sink stops sharing the folder with the buffer"
wait_for 'linked A B'; sleep 3
n=$(grep -c 'msg=disconnected' "$LAB/B.log")
apiw A PATCH /rest/config/folders/cam "{\"devices\":[{\"deviceID\":\"$(id A)\"}]}"
sleep 5; wait_for 'linked A B'
add unshared.jpg 3000000; scan
soon "buffer takes a new file" 'cached unshared.jpg'
sleep 5
soon "status says that the sink does not share it" '[ "$(bstat "sinks[0].sharing")" = false ]' 10
ok "the connection stays up" 'linked A B && [ "$(grep -c "msg=disconnected" "$LAB/B.log")" -le $((n + 1)) ]'
apiw A PATCH /rest/config/folders/cam "{\"devices\":[{\"deviceID\":\"$(id A)\"},{\"deviceID\":\"$(id B)\"}]}"
soon "the file arrives once it is shared again" 'on_archive unshared.jpg' 60
echo "7. the sink shares the folder encrypted"
share_b() { apiw A PATCH /rest/config/folders/cam "{\"devices\":[{\"deviceID\":\"$(id A)\"},{\"deviceID\":\"$(id B)\",\"encryptionPassword\":\"$1\"}]}"; }
share_b secret
soon "the status says so" '[ "$(bstat "sinks[0].encrypted")" = true ] && bstat lastError | grep -q encrypted' 60
add plain.jpg 3000000; scan
soon "buffer takes a new file" 'cached plain.jpg'
sleep 5; ok "and keeps it" '[ "$(bstat cachedFiles)" = 1 ] && ! on_archive plain.jpg'
share_b ""
soon "it arrives once the password is removed" 'on_archive plain.jpg' 90
soon "the error is gone" '[ "$(bstat "sinks[0].encrypted")" = false ] && ! bstat lastError | grep -q encrypted' 10
soon "buffer is empty" '[ "$(bstat cachedFiles)" = 0 ]'
ok "sink applied no deletes" '[ "$(archive_deletes)" = 0 ]'
finish
