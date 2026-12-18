# Shared helpers for the integration tests (sourced, not run).
# Three isolated local nodes, each with its own home and ports:
#   C = source (send-only, the phone), B = stbuffer, A = sink (receive-only, the
#   archive), D = optional second sink (set SINKS="A D"). C, A, D are stock Syncthing.
# Nodes never use default ports, discovery, relays or NAT traversal.
ST=${ST:-syncthing}; SB=${SB:-./bin/stbuffer}; KEY=smoke-key; CAM=DCIM/Camera
LAB=$(mktemp -d)
trap 'kill $(jobs -p) 2>/dev/null || true; wait 2>/dev/null || true; echo "lab: $LAB"' EXIT  # wait: frees the ports for the next run
SINKS=${SINKS:-A}
# stbuffer's own waits (grace periods, retries, re-checks) take a quarter as long.
export STBUFFER_TIME_SCALE=${STBUFFER_TIME_SCALE:-0.25}
# PORTS=n moves every port by 10*n, so that several suites can run at once.
port()  { local p; case $1 in C) p=18381;; B) p=18390;; A) p=18383;; D) p=18384;; esac; echo $((p + 10 * ${PORTS:-0})); }
sport() { local p; case $1 in C) p=23001;; B) p=23002;; A) p=23003;; D) p=23004;; esac; echo $((p + 10 * ${PORTS:-0})); }
id()    { cat "$LAB/$1.id"; }
api()   { curl -s -H "X-API-Key: $KEY" "http://127.0.0.1:$(port "$1")$2"; }
apiw()  { curl -sf -X "$2" -H "X-API-Key: $KEY" -H 'Content-Type: application/json' "http://127.0.0.1:$(port "$1")$3" -d "$4" >/dev/null; }
try_for()  { local i; for i in $(seq "$1"); do eval "$2" && return 0; sleep 1; done; return 1; }
wait_for() { try_for 120 "$1" || { echo "TIMEOUT: $1"; exit 1; }; }

start_buffer() { $SB -home "$LAB/B" -gui "127.0.0.1:$(port B)" >> "$LAB/B.log" 2>&1 & BPID=$!; }
stop_buffer()  { kill "$BPID"; wait "$BPID" 2>/dev/null || true; }

# start_lab QUOTA_BYTES
start_lab() {
  local n devs="" roles=""
  for n in C B $SINKS; do
    ! nc -z 127.0.0.1 "$(port $n)" 2>/dev/null && ! nc -z 127.0.0.1 "$(sport $n)" 2>/dev/null || { echo "port $(port $n) or $(sport $n) is already in use"; exit 1; }
  done
  mkdir -p "$LAB"/{B,spool,C-data/$CAM}
  for n in C $SINKS; do
    mkdir -p "$LAB/$n" "$LAB/$n-data"
    $ST generate --home="$LAB/$n" >/dev/null 2>&1
    $ST device-id --home="$LAB/$n" > "$LAB/$n.id"
    # Set before the first start, so a node never opens a default port or announces itself.
    sed -i.bak -E \
      -e 's#<(globalAnnounceEnabled|localAnnounceEnabled|relaysEnabled|natEnabled|crashReportingEnabled)>true<#<\1>false<#' \
      -e 's#<urAccepted>[^<]*<#<urAccepted>-1<#' \
      -e 's#<reconnectionIntervalS>[^<]*<#<reconnectionIntervalS>5<#' \
      -e 's#<limitBandwidthInLan>false<#<limitBandwidthInLan>true<#' \
      -e "s#<listenAddress>[^<]*<#<listenAddress>tcp://127.0.0.1:$(sport $n)<#" "$LAB/$n/config.xml"
  done
  $SB -home "$LAB/B" -device-id > "$LAB/B.id"
  for n in $SINKS; do
    devs="$devs,{\"id\":\"$(id $n)\",\"name\":\"sink-$n\",\"addresses\":[\"tcp://127.0.0.1:$(sport $n)\"]}"
    roles="$roles,{\"id\":\"$(id $n)\",\"role\":\"sink\"}"
  done
  cat > "$LAB/B/config.json" <<JSON
{"deviceName":"buffer","listenAddress":"tcp://127.0.0.1:$(sport B)","minFreeBytes":0,
 "devices":[{"id":"$(id C)","name":"phone","addresses":["tcp://127.0.0.1:$(sport C)"]}$devs],
 "folders":[{"id":"cam","label":"Camera","spoolDir":"$LAB/spool","quotaBytes":$1,
   "devices":[{"id":"$(id C)","role":"source"}$roles]}]}
JSON
  for n in C $SINKS; do STNOUPGRADE=1 $ST serve --home="$LAB/$n" --no-browser --gui-address="http://127.0.0.1:$(port $n)" --gui-apikey=$KEY > "$LAB/$n.log" 2>&1 & done
  for n in C $SINKS; do wait_for "api $n /rest/system/ping | grep -q pong"; done
}

# peer NODE OTHER: NODE gets OTHER as a device (static address).
peer() { apiw "$1" POST /rest/config/devices "{\"deviceID\":\"$(id "$2")\",\"name\":\"$2\",\"addresses\":[\"tcp://127.0.0.1:$(sport "$2")\"]}"; }
# share NODE PEER...: NODE shares the camera folder with the peers.
share() {
  local n=$1 devs="" d opts; shift
  for d in "$@"; do devs="$devs${devs:+,}{\"deviceID\":\"$(id "$d")\"}"; done
  if [ "$n" = C ]; then opts='"type":"sendonly"'
  else opts='"type":"receiveonly","ignoreDelete":true,"versioning":{"type":"trashcan","params":{"cleanoutDays":"0"}}'; fi
  apiw "$n" POST /rest/config/folders "{\"id\":\"cam\",\"path\":\"$LAB/$n-data\",$opts,\"rescanIntervalS\":3600,\"fsWatcherEnabled\":false,\"devices\":[$devs]}"
}
scan() { apiw C POST "/rest/db/scan?folder=cam" ''; }
add()  { head -c "$2" /dev/urandom > "$LAB/C-data/$CAM/$1"; }  # add NAME BYTES (then scan)
on_sink()      { cmp -s "$LAB/C-data/$CAM/$2" "$LAB/$1-data/$CAM/$2"; }  # on_sink NODE FILE
on_archive()   { on_sink A "$1"; }
bstat()        { curl -s "http://127.0.0.1:$(port B)/rest/status" | jq -r ".folders[0].$1"; }
spool_empty()  { [ -z "$(ls "$LAB/spool")" ] && [ -z "$(ls "$LAB/spool/.partial" 2>/dev/null)" ]; }
knows_deleted() { [ "$(api "$1" "/rest/db/file?folder=cam&file=$CAM/$2" | jq .global.deleted 2>/dev/null)" = true ]; }  # knows_deleted NODE FILE
archive_deletes() { api A "/rest/events?since=0&timeout=1&events=ItemFinished" | jq '[.[]|select(.data.action=="delete")]|length'; }

# --- checks: keep going after a failure, report at the end ---
FAILS=0
ok()    { if eval "$2"; then echo "  ok    $1"; else echo "  FAIL  $1"; FAILS=$((FAILS+1)); fi; }
soon()  { ok "$1" "try_for ${3:-60} '$2'"; }
set_dev() { apiw "$1" PATCH "/rest/config/devices/$(id "$2")" "$3"; }
cut()   { set_dev "$1" "$2" '{"paused":true}'; wait_for "! linked $1 $2"; }
join()  { set_dev "$1" "$2" '{"paused":false}'; }
linked() { [ "$(api "$1" /rest/system/connections | jq -r ".connections[\"$(id "$2")\"].connected")" = true ]; }
fetched() { grep -q "msg=fetching .*$1" "$LAB/B.log"; }
cached()  { grep -q "msg=cached .*$1" "$LAB/B.log"; }
idle()    { spool_empty && [ "$(bstat cachedFiles)" = 0 ] && [ "$(bstat pendingFiles)" = 0 ]; }
finish()  { [ $FAILS = 0 ] && echo PASS || { echo "$FAILS check(s) FAILED"; exit 1; }; }
