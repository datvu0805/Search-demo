#!/bin/sh
# Chạy trong container debezium-init (alpine + curl).
# - Đợi Kafka Connect sẵn sàng rồi đăng ký 2 connector từ /connectors/*.json.
# - Sau đó poll trạng thái task: task FAILED (thường do bảng Postgres chưa kịp tạo
#   lúc connector đăng ký lần đầu) thì restart, tối đa ~5 phút.
# - Container thoát 0 khi xong (kể cả khi connector đã tồn tại -> 409, bỏ qua).
set -e
CONNECT_URL="${CONNECT_URL:-http://debezium:8083}"

echo "[init] Cho Connect khoi dong..."
until curl -sf "$CONNECT_URL/connectors" > /dev/null; do sleep 3; done

for f in /connectors/*.json; do
  echo "[init] Dang ky $f..."
  curl -sf -X POST "$CONNECT_URL/connectors" \
    -H "Content-Type: application/json" \
    -d @"$f" > /dev/null || echo "[init] $f da ton tai hoac loi, bo qua."
done

# Self-heal: restart task FAILED cho tới khi RUNNING (bảng tạo sau cũng tự khỏi).
echo "[init] Kiem tra task connector..."
for i in $(seq 1 30); do
  FAILED=""
  for c in product-connector inventory-connector; do
    STATE=$(curl -s "$CONNECT_URL/connectors/$c/status" | grep -o '"state":"[A-Z]*"' | head -2 | tail -1 || true)
    if [ "$STATE" != '"state":"RUNNING"' ]; then
      FAILED="$FAILED $c"
    fi
  done
  if [ -z "$FAILED" ]; then
    echo "[init] Tat ca task RUNNING."
    break
  fi
  echo "[init] Cho task khoi phuc:$FAILED (lan $i/30) - restart..."
  for c in $FAILED; do
    curl -sf -X POST "$CONNECT_URL/connectors/$c/tasks/0/restart" > /dev/null || true
  done
  sleep 10
done

echo "[init] Xong."
