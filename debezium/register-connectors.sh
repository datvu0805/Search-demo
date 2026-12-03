#!/bin/sh
# Script đăng ký 2 connector Debezium (product + inventory) lên Kafka Connect.
# - Được mount vào container debezium và gọi sau khi Connect sẵn sàng.
# - Mỗi connector đọc WAL 1 Postgres rồi bắn event lên Kafka topic riêng.

set -e
echo "[debezium] Cho Connect khoi dong..."
until curl -s http://localhost:8083/connectors > /dev/null; do sleep 3; done

# --- Connector 1: đọc bảng products từ productdb ---
echo "[debezium] Dang ky product-connector..."
curl -s -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d '{
    "name": "product-connector",
    "config": {
      "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
      "database.hostname": "productdb",
      "database.port": "5432",
      "database.user": "demo",
      "database.password": "demo",
      "database.dbname": "productdb",
      "topic.prefix": "dbserver1",
      "table.include.list": "public.products",
      "plugin.name": "pgoutput",
      "slot.name": "product_slot",
      "publication.autocreate.mode": "all_tables"
    }
  }' || true

# --- Connector 2: đọc bảng inventory từ inventorydb ---
echo "[debezium] Dang ky inventory-connector..."
curl -s -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d '{
    "name": "inventory-connector",
    "config": {
      "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
      "database.hostname": "inventorydb",
      "database.port": "5432",
      "database.user": "demo",
      "database.password": "demo",
      "database.dbname": "inventorydb",
      "topic.prefix": "dbserver2",
      "table.include.list": "public.inventory",
      "plugin.name": "pgoutput",
      "slot.name": "inventory_slot",
      "publication.autocreate.mode": "all_tables"
    }
  }' || true

echo "[debezium] Xong."
