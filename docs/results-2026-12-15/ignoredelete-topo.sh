source "$(dirname "$0")/env.sh"
adddev C B; adddev C A; adddev B C; adddev B A; adddev A C; adddev A B
addfolder C sendreceive B A
addfolder B receiveonly C A
addfolder A receiveonly C B
apiw A PATCH /rest/config/folders/bk '{"ignoreDelete":true,"versioning":{"type":"staggered","params":{"maxAge":"0","cleanInterval":"3600"},"cleanupIntervalS":3600}}'
