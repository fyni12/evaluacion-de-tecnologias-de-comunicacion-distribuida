#!/usr/bin/env bash
set -euo pipefail

TLS_ENABLED=${RMQ_TLS_ENABLED:-false}
AMQP_PORT=${RMQ_AMQP_PORT:-5672}
AMQPS_PORT=${RMQ_AMQPS_PORT:-5671}
MANAGEMENT_PORT=${RMQ_MANAGEMENT_PORT:-15672}
VM_MEMORY_HIGH_WATERMARK=${RMQ_VM_MEMORY_HIGH_WATERMARK:-0.7}
DISK_FREE_LIMIT=${RMQ_DISK_FREE_LIMIT:-1GB}
HEARTBEAT=${RMQ_HEARTBEAT:-60}
FRAME_MAX=${RMQ_FRAME_MAX:-131072}
TLS_CA_FILE=${RMQ_TLS_CA_FILE:-/etc/rabbitmq/certs/ca.crt}
TLS_CERT_FILE=${RMQ_TLS_CERT_FILE:-/etc/rabbitmq/certs/server.crt}
TLS_KEY_FILE=${RMQ_TLS_KEY_FILE:-/etc/rabbitmq/certs/server.key}
FAIL_IF_NO_PEER_CERT=${RMQ_FAIL_IF_NO_PEER_CERT:-true}
ENABLE_EXTERNAL_AUTH=${RMQ_ENABLE_EXTERNAL_AUTH:-false}

if [ "${TLS_ENABLED}" = "true" ]; then
  for f in "${TLS_CA_FILE}" "${TLS_CERT_FILE}" "${TLS_KEY_FILE}"; do
    if [ ! -f "${f}" ]; then
      echo "ERROR: Required RabbitMQ TLS file not found: ${f}" >&2
      exit 1
    fi
  done

  cat > /etc/rabbitmq/rabbitmq.conf <<EOF
listeners.tcp = none
listeners.ssl.default = ${AMQPS_PORT}
management.tcp.port = ${MANAGEMENT_PORT}

ssl_options.cacertfile = ${TLS_CA_FILE}
ssl_options.certfile = ${TLS_CERT_FILE}
ssl_options.keyfile = ${TLS_KEY_FILE}
ssl_options.verify = verify_peer
ssl_options.fail_if_no_peer_cert = ${FAIL_IF_NO_PEER_CERT}
ssl_options.versions.1 = tlsv1.3
ssl_options.versions.2 = tlsv1.2

vm_memory_high_watermark.relative = ${VM_MEMORY_HIGH_WATERMARK}
disk_free_limit.absolute = ${DISK_FREE_LIMIT}
heartbeat = ${HEARTBEAT}
frame_max = ${FRAME_MAX}
EOF

  if [ "${ENABLE_EXTERNAL_AUTH}" = "true" ]; then
    rabbitmq-plugins enable --offline rabbitmq_auth_mechanism_ssl
    cat >> /etc/rabbitmq/rabbitmq.conf <<EOF
auth_mechanisms.1 = EXTERNAL
auth_mechanisms.2 = PLAIN
ssl_cert_login_from = common_name
EOF
  fi
fi

exec docker-entrypoint.sh "$@"
