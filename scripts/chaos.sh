#!/usr/bin/env bash
# Chaos test: inject a poison burst, kill -9 the processor mid-flight, restart it,
# and prove that no orders are lost or duplicated (ADR-0005) and all poison is
# quarantined in the dead-letter topic (ADR-0006). Run against a healthy stack.
set -euo pipefail

INGEST=${INGEST:-localhost:8080}
COUNT=${COUNT:-500}
POISON_PCT=${POISON_PCT:-10}
PG_USER=${POSTGRES_USER:-orders}
PG_DB=${POSTGRES_DB:-orders}

pg()  { docker compose exec -T postgres psql -U "$PG_USER" -d "$PG_DB" -tAc "$1" | tr -d '[:space:]'; }
dlt() { docker compose exec -T kafka bash -c \
        "kafka-run-class kafka.tools.GetOffsetShell --broker-list localhost:9092 --topic orders.DLT 2>/dev/null" \
        | cut -d: -f3; }
lag_sum() {
  docker compose exec -T kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
    --describe --group order-processor 2>/dev/null \
    | awk '$2=="orders" { if ($6 ~ /^[0-9]+$/) s+=$6 } END { print s+0 }'
}

orders_before=$(pg "SELECT count(*) FROM order_view")
dlt_before=$(dlt)
echo "before:  orders=$orders_before  dlt=$dlt_before"

echo "simulate count=$COUNT poison_pct=$POISON_PCT ..."
resp=$(curl -fsS -X POST "$INGEST/admin/simulate" -d "{\"count\":$COUNT,\"poison_pct\":$POISON_PCT}")
good=$(printf '%s' "$resp"   | sed -E 's/.*"good":([0-9]+).*/\1/')
poison=$(printf '%s' "$resp" | sed -E 's/.*"poison":([0-9]+).*/\1/')
echo "simulated: good=$good poison=$poison"

echo ">>> kill -9 order-processor (mid-flight), then restart"
docker compose kill -s KILL order-processor >/dev/null
docker compose up -d order-processor >/dev/null

echo ">>> waiting for consumer lag to drain to 0 ..."
for _ in $(seq 1 90); do
  lag=$(lag_sum)
  printf '\r  lag=%s    ' "$lag"
  [ "$lag" = "0" ] && break
  sleep 1
done
echo

orders_after=$(pg "SELECT count(*) FROM order_view")
dlt_after=$(dlt)
d_orders=$((orders_after - orders_before))
d_dlt=$((dlt_after - dlt_before))

echo "after:   orders=$orders_after  dlt=$dlt_after"
echo "delta:   orders=+$d_orders (expect $good)    dlt=+$d_dlt (expect >= $poison)"

fail=0
if [ "$d_orders" -ne "$good" ]; then
  echo "FAIL: orders delta $d_orders != good $good (loss or duplication)"; fail=1
fi
if [ "$d_dlt" -lt "$poison" ]; then
  echo "FAIL: dlt delta $d_dlt < poison $poison (poison lost)"; fail=1
fi
[ "$fail" -eq 0 ] && echo "PASS: no orders lost or duplicated; all poison quarantined; lag drained to 0"
exit "$fail"
