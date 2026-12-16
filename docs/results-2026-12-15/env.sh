export ST=${ST:-/tmp/st/syncthing-linux-amd64-v2.1.7/syncthing}
export KEY=lab-api-key
export LAB=${LAB:-/tmp/lab}
port() { case $1 in C) echo 8381;; B) echo 8382;; A) echo 8383;; esac; }
sport() { case $1 in C) echo 22001;; B) echo 22002;; A) echo 22003;; esac; }
api()  { local n=$1; shift; curl -s -H "X-API-Key: $KEY" "http://127.0.0.1:$(port $n)$@"; }
apiw() { local n=$1 m=$2 p=$3; shift 3; curl -s -X "$m" -H "X-API-Key: $KEY" -H 'Content-Type: application/json' "http://127.0.0.1:$(port $n)$p" -d "$@"; }
id() { cat $LAB/$1.id; }
start() { (STNOUPGRADE=1 nohup $ST serve --home=$LAB/$1 --no-browser --no-upgrade --gui-address=http://127.0.0.1:$(port $1) --gui-apikey=$KEY >> $LAB/$1.log 2>&1 & echo $! > $LAB/$1.pid); for i in $(seq 60); do api $1 /rest/system/ping >/dev/null 2>&1 && break; sleep 0.5; done; }
stop() { kill $(cat $LAB/$1.pid) 2>/dev/null; sleep 2; }
adddev () 
{ 
    apiw $1 POST /rest/config/devices "{\"deviceID\":\"$(id $2)\",\"name\":\"$2\",\"addresses\":[\"tcp://127.0.0.1:$(sport $2)\"]}"
}
addfolder () 
{ 
    local n=$1 t=$2;
    shift 2;
    local devs=$(for d in "$@";
do
    printf '{"deviceID":"%s"},' $(id $d);
done);
    apiw $n POST /rest/config/folders "{\"id\":\"bk\",\"label\":\"bk\",\"path\":\"$LAB/$n-data\",\"type\":\"$t\",\"rescanIntervalS\":10,\"devices\":[${devs%,}]}"
}
