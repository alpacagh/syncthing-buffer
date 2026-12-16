obs () 
{ 
    echo "--- $(date +%T) $1";
    echo -n "B progress: ";
    api B "/rest/db/status?folder=bk" | jq -c '{inSyncBytes,needBytes}';
    echo -n "A avail: ";
    api A "/rest/db/file?folder=bk&file=big.bin" | jq -c .availability;
    echo -n "A errors: ";
    api A "/rest/folder/errors?folder=bk" | jq -c '[.errors[]?.error]';
    echo -n "A inBytes: ";
    api A /rest/system/connections | jq -c ".connections|{B:.\"$(id B)\".inBytesTotal,C:.\"$(id C)\".inBytesTotal}";
    echo -n "A RemoteDownloadProgress events: ";
    api A "/rest/events?events=RemoteDownloadProgress&since=0&timeout=1" | jq -c '[.[]|select(.data.device=="'$(id B)'")]|length';
    ls -la $LAB/A-data | grep -c syncthing
}
