#!/usr/bin/env bash
set -euo pipefail

PORT=${PORT:-9092}
HOST=${REDPANDA_HOST:-localhost}
TLS_ENABLED=${REDPANDA_TLS_ENABLED:-false}
REQUIRE_CLIENT_AUTH=${REDPANDA_REQUIRE_CLIENT_AUTH:-true}
ENABLE_SASL=${REDPANDA_ENABLE_SASL:-false}
TLS_CERT_FILE=${REDPANDA_TLS_CERT_FILE:-/etc/redpanda/certs/server.crt}
TLS_KEY_FILE=${REDPANDA_TLS_KEY_FILE:-/etc/redpanda/certs/server.key}
TLS_CA_FILE=${REDPANDA_TLS_CA_FILE:-/etc/redpanda/certs/ca.crt}
ADMIN_CLIENT_CERT=${REDPANDA_ADMIN_CLIENT_CERT:-/etc/redpanda/certs/client.crt}
ADMIN_CLIENT_KEY=${REDPANDA_ADMIN_CLIENT_KEY:-/etc/redpanda/certs/client.key}
SUPERUSER=${REDPANDA_SUPERUSER:-admin}

if [ "${TLS_ENABLED}" = "true" ]; then
  for f in "${TLS_CERT_FILE}" "${TLS_KEY_FILE}" "${TLS_CA_FILE}"; do
    if [ ! -f "${f}" ]; then
      echo "ERROR: Required Redpanda TLS file not found: ${f}" >&2
      exit 1
    fi
  done

  AUTH_METHOD="none"
  if [ "${ENABLE_SASL}" = "true" ]; then
    AUTH_METHOD="sasl"
  elif [ "${REQUIRE_CLIENT_AUTH}" = "true" ]; then
    AUTH_METHOD="mtls_identity"
  fi

  cat > /etc/redpanda/redpanda.yaml <<EOF
redpanda:
  data_directory: /var/lib/redpanda/data
  node_id: 0
  seed_servers: []
  rpc_server:
    address: 0.0.0.0
    port: 33145
  advertised_rpc_api:
    address: 127.0.0.1
    port: 33145
  kafka_api:
    - name: tls_listener
      address: 0.0.0.0
      port: ${PORT}
      authentication_method: ${AUTH_METHOD}
  advertised_kafka_api:
    - name: tls_listener
      address: ${HOST}
      port: ${PORT}
  kafka_api_tls:
    - name: tls_listener
      enabled: true
      key_file: ${TLS_KEY_FILE}
      cert_file: ${TLS_CERT_FILE}
      truststore_file: ${TLS_CA_FILE}
      require_client_auth: ${REQUIRE_CLIENT_AUTH}
  admin:
    - address: 0.0.0.0
      port: 9644

cluster:
  kafka_batch_max_bytes: 16777216
  auto_create_topics_enabled: true
  enable_sasl: ${ENABLE_SASL}
  superusers:
    - ${SUPERUSER}

rpk:
  admin_api:
    addresses:
      - 127.0.0.1:9644
EOF

  /entrypoint.sh "$@" &
else
  /entrypoint.sh "$@" \
    --kafka-addr "0.0.0.0:${PORT}" \
    --advertise-kafka-addr "${HOST}:${PORT}" &
fi
REDPANDA_PID=$!

echo "Waiting for Redpanda to become healthy..."
until rpk cluster health --watch --exit-when-healthy 2>/dev/null; do
  sleep 1
done

RPK_TLS_ARGS=()
if [ "${TLS_ENABLED}" = "true" ]; then
  RPK_TLS_ARGS+=(--tls-enabled --tls-truststore "${TLS_CA_FILE}")
  if [ "${REQUIRE_CLIENT_AUTH}" = "true" ] && [ -f "${ADMIN_CLIENT_CERT}" ] && [ -f "${ADMIN_CLIENT_KEY}" ]; then
    RPK_TLS_ARGS+=(--tls-cert "${ADMIN_CLIENT_CERT}" --tls-key "${ADMIN_CLIENT_KEY}")
  fi
fi

echo "Creating initial topics..."
rpk topic create comms.broadcast --brokers "${HOST}:${PORT}" "${RPK_TLS_ARGS[@]}" --partitions 1 --replicas 1 || true
rpk topic create comms.multicast.grupo1 --brokers "${HOST}:${PORT}" "${RPK_TLS_ARGS[@]}" --partitions 3 --replicas 1 || true
rpk topic create comms.ttl --brokers "${HOST}:${PORT}" "${RPK_TLS_ARGS[@]}" -c retention.ms=5000 --partitions 1 --replicas 1 || true

echo "Redpanda ready and topics created."
wait $REDPANDA_PID