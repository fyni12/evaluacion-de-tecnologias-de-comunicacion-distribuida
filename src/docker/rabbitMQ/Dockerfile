FROM rabbitmq:4-management

# Valores por defecto para las variables interpoladas en rabbitmq.conf
# Pueden sobrescribirse al lanzar el contenedor (-e / docker-compose)
ENV RMQ_AMQP_PORT=5672 \
    RMQ_MANAGEMENT_PORT=15672 \
    RMQ_VM_MEMORY_HIGH_WATERMARK=0.7 \
    RMQ_DISK_FREE_LIMIT=1GB \
    RMQ_HEARTBEAT=60 \
    RMQ_FRAME_MAX=131072

COPY --chown=rabbitmq:rabbitmq ./rabbitmq.conf /etc/rabbitmq/rabbitmq.conf

EXPOSE 5672 15672

HEALTHCHECK --interval=10s --timeout=5s --retries=5 \
    CMD rabbitmq-diagnostics -q ping
