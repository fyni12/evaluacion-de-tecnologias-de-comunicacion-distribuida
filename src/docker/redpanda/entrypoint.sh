#!/usr/bin/env bash
set -e

PORT=${PORT:-9092}
HOST=${REDPANDA_HOST:-localhost}

# Arrancamos pasando las direcciones Kafka directamente
/entrypoint.sh "$@" \
  --kafka-addr "0.0.0.0:${PORT}" \
  --advertise-kafka-addr "${HOST}:${PORT}" &
REDPANDA_PID=$!

echo "Esperando a que Redpanda esté listo..."
until rpk cluster health --watch --exit-when-healthy 2>/dev/null; do
  sleep 1
done

echo "Creando topics iniciales..."
rpk topic create comms.unicast --brokers "127.0.0.1:${PORT}" --partitions 3 --replicas 1 || true
rpk topic create comms.broadcast --brokers "127.0.0.1:${PORT}" --partitions 1 --replicas 1 || true
rpk topic create comms.multicast.grupo1 --brokers "127.0.0.1:${PORT}" --partitions 3 --replicas 1 || true
rpk topic create comms.ttl --brokers "127.0.0.1:${PORT}" -c retention.ms=5000 --partitions 1 --replicas 1 || true

echo "Redpanda listo y topics creados."
wait $REDPANDA_PID