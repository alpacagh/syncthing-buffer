source "$(dirname "$0")/env.sh"
pkill -f "syncthing serve --home=/tmp/lab" ; sleep 1
rm -rf $LAB; mkdir -p $LAB
for n in C B A; do
  $ST generate --home=$LAB/$n --no-port-probing >/dev/null 2>&1
  $ST device-id --home=$LAB/$n > $LAB/$n.id 2>/dev/null || grep -o 'id="[^"]*"' $LAB/$n/config.xml | head -1 | cut -d'"' -f2 > $LAB/$n.id
  mkdir -p $LAB/$n-data
  start $n
  apiw $n PATCH /rest/config/options "{\"listenAddresses\":[\"tcp://127.0.0.1:$(sport $n)\"],\"globalAnnounceEnabled\":false,\"localAnnounceEnabled\":false,\"relaysEnabled\":false,\"natEnabled\":false,\"urAccepted\":-1,\"crashReportingEnabled\":false,\"autoUpgradeIntervalH\":0}"
done
for n in C B A; do stop $n; start $n; done
