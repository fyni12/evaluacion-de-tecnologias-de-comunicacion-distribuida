#!/usr/bin/env bash
set -e

KAFKA_PORT=${REDPANDA_KAFKA_PORT:-9092}
ADVERTISED_HOST=${REDPANDA_ADVERTISED_HOST:-localhost}

# Arrancamos pasando las direcciones Kafka directamente
/entrypoint.sh "$@" \
  --kafka-addr "0.0.0.0:${KAFKA_PORT}" \
  --advertise-kafka-addr "${ADVERTISED_HOST}:${KAFKA_PORT}" &
REDPANDA_PID=$!

echo "Esperando a que Redpanda esté listo..."
until rpk cluster health --watch --exit-when-healthy 2>/dev/null; do
  sleep 1
done

echo "Creando topics iniciales..."
rpk topic create comms.unicast --partitions 3 --replicas 1 || true
rpk topic create comms.broadcast --partitions 1 --replicas 1 || true
rpk topic create comms.multicast.grupo1 --partitions 3 --replicas 1 || true
rpk topic create comms.ttl -c retention.ms=5000 --partitions 1 --replicas 1 || true

echo "Redpanda listo y topics creados."
wait $REDPANDA_PID