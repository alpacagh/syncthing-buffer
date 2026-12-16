#!/usr/bin/env bash
# Test phone (C) and archive (A) on the Mac for a stbuffer running on another
# machine, such as the Pi. Unlike smoke.sh and direct.sh, everything stays
# running and nothing is cleaned up. Data is in dev-home/pi-test.
#   pi-lab.sh up        create (first time) and start the phone and the archive
#   pi-lab.sh stop      stop them, keeping all data
#   pi-lab.sh connect   link them with each other and the buffer, and configure the buffer
# Env (the defaults for BUF and SPOOL are examples, set your own):
#   BUF=<buffer's LAN IP> SPOOL=<spool directory on the buffer>
#   MAC=<this machine's LAN IP> QUOTA=<bytes>
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
LAB=$PWD/dev-home/pi-test
BUF=${BUF:-192.168.1.50}; MAC=${MAC:-$(ipconfig getifaddr en0)}; QUOTA=${QUOTA:-1073741824}
# Reuse the helpers, but neither the temporary directory nor the cleanup.
eval "$(grep -vE '^(LAB=|trap )' test/integration/lib.sh)"
# Own ports and key: smoke.sh and direct.sh must never reach these instances.
KEY=pi-test-key
port()  { case $1 in C) echo 18481;; A) echo 18483;; esac; }
sport() { case $1 in C) echo 24001;; A) echo 24003;; esac; }
bufid() { curl -sf "http://$BUF:8390/rest/status" | jq -r .myID; }
up() {
  local n
  mkdir -p "$LAB"/{C,A,C-data/$CAM,A-data}
  for n in C A; do
    if [ ! -f "$LAB/$n/config.xml" ]; then
      $ST generate --home="$LAB/$n" >/dev/null 2>&1
      $ST device-id --home="$LAB/$n" > "$LAB/$n.id"
      sed -i.bak -E \
        -e 's#<(globalAnnounceEnabled|localAnnounceEnabled|relaysEnabled|natEnabled|crashReportingEnabled)>true<#<\1>false<#' \
        -e 's#<urAccepted>[^<]*<#<urAccepted>-1<#' \
        -e 's#<reconnectionIntervalS>[^<]*<#<reconnectionIntervalS>5<#' \
        -e 's#<limitBandwidthInLan>false<#<limitBandwidthInLan>true<#' \
        -e "s#<listenAddress>[^<]*<#<listenAddress>tcp://0.0.0.0:$(sport $n)<#" "$LAB/$n/config.xml"
    fi
    api $n /rest/system/ping | grep -q pong && continue
    STNOUPGRADE=1 nohup $ST serve --home="$LAB/$n" --no-browser --gui-address="http://127.0.0.1:$(port $n)" --gui-apikey=$KEY >> "$LAB/$n.log" 2>&1 < /dev/null &
  done
  wait_for 'api C /rest/system/ping | grep -q pong && api A /rest/system/ping | grep -q pong'
  echo "phone   http://127.0.0.1:$(port C)  files: $LAB/C-data/$CAM"
  echo "archive http://127.0.0.1:$(port A)  files: $LAB/A-data/$CAM"
}
stop() { local n; for n in C A; do apiw $n POST /rest/system/shutdown '' && echo "stopped $n"; done; }
dev() { apiw "$1" POST /rest/config/devices "{\"deviceID\":\"$2\",\"name\":\"$3\",\"addresses\":[\"$4\"]}"; }
connect() {
  bufid > "$LAB/B.id"
  dev C "$(id A)" test-archive "tcp://127.0.0.1:$(sport A)"; dev C "$(id B)" buffer "tcp://$BUF:22000"
  dev A "$(id C)" test-phone "tcp://127.0.0.1:$(sport C)";  dev A "$(id B)" buffer dynamic
  share C B A; share A B C
  curl -sf -X PUT -H 'X-Stbuffer: 1' "http://$BUF:8390/rest/config" -d "{\"deviceName\":\"pi-buffer\",\"listenAddress\":\"tcp://0.0.0.0:22000\",\"minFreeBytes\":1073741824,
   \"devices\":[{\"id\":\"$(id C)\",\"name\":\"test-phone\",\"addresses\":[\"dynamic\"]},{\"id\":\"$(id A)\",\"name\":\"test-archive\",\"addresses\":[\"tcp://$MAC:$(sport A)\"]}],
   \"folders\":[{\"id\":\"cam\",\"label\":\"Camera (test)\",\"spoolDir\":\"$SPOOL\",\"quotaBytes\":$QUOTA,\"devices\":[{\"id\":\"$(id C)\",\"role\":\"source\"},{\"id\":\"$(id A)\",\"role\":\"sink\"}]}]}" >/dev/null
}
SPOOL=${SPOOL:-/home/pi/stbuffer/spool}
case "${1:-}" in up|stop|connect) "$1" ;; lib) ;; *) sed -n '2,10p' "$0"; exit 1 ;; esac
