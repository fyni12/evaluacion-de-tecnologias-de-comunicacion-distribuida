FROM rabbitmq:latest

# Valores por defecto para las variables interpoladas en rabbitmq.conf
# Pueden sobrescribirse al lanzar el contenedor (-e / docker-compose)
ENV RMQ_AMQP_PORT=5672 \
    RMQ_AMQPS_PORT=5671 \
    RMQ_MANAGEMENT_PORT=15672 \
    RMQ_TLS_ENABLED=false \
    RMQ_FAIL_IF_NO_PEER_CERT=true \
    RMQ_ENABLE_EXTERNAL_AUTH=false \
    RMQ_VM_MEMORY_HIGH_WATERMARK=0.7 \
    RMQ_DISK_FREE_LIMIT=1GB \
    RMQ_HEARTBEAT=60 \
    RMQ_FRAME_MAX=131072

COPY --chown=rabbitmq:rabbitmq ./rabbitmq.conf /etc/rabbitmq/rabbitmq.conf
COPY ./entrypoint.sh /usr/local/bin/custom-entrypoint.sh
RUN chmod +x /usr/local/bin/custom-entrypoint.sh

EXPOSE 5672 5671 15672

ENTRYPOINT ["/usr/local/bin/custom-entrypoint.sh"]
CMD ["rabbitmq-server"]

HEALTHCHECK --interval=10s --timeout=5s --retries=5 \
    CMD rabbitmq-diagnostics -q ping
