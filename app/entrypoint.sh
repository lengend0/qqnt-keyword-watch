#!/bin/sh
# 鍚屾椂杩愯 watcher 涓?watchdog, 浠讳竴杩涚▼閫€鍑哄垯鏁翠綋閫€鍑? 浜ょ粰 docker 閲嶅惎绛栫暐
set -u
if [ "${SELFTEST:-0}" = "1" ]; then
  python /app/diag2.py || true
  python /app/selftest.py || true
fi
python /app/watcher.py &
W=$!
python /app/watchdog.py &
D=$!
trap 'kill $W $D 2>/dev/null' TERM INT
while kill -0 $W 2>/dev/null && kill -0 $D 2>/dev/null; do
  sleep 5
done
echo "one of the processes exited, shutting down"
kill $W $D 2>/dev/null
wait 2>/dev/null
exit 1
