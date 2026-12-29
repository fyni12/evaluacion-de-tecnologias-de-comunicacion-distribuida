import logging
import threading
import time
import uuid
from typing import Callable, Optional

from confluent_kafka import Consumer, KafkaError

from communications.Strategies import (
    EndpointConfig,
    MessageEnvelope,
    ReceiverStrategy,
    Topology,
    Reliability
)

logger = logging.getLogger(__name__)


class KafkaConsumer(ReceiverStrategy):
    """Implementación de ReceiverStrategy sobre Redpanda / Kafka."""

    _BROADCAST_TOPIC = "comms.broadcast"
    _MULTICAST_TOPIC_PREFIX = "comms.multicast."
    _UNICAST_TOPIC_PREFIX = "comms.unicast."
    _DEFAULT_UNICAST_NAME = "receiver-1"

    def __init__(self, config: EndpointConfig, on_message: Callable[[MessageEnvelope], None]):
        super().__init__(config, on_message)
        self.consumer: Optional[Consumer] = None
        self._stop_event = threading.Event()
        self._poll_thread: Optional[threading.Thread] = None

    def _resolve_unicast_name(self, topic_or_group: Optional[str]) -> str:
        if topic_or_group is not None and topic_or_group.strip():
            return topic_or_group.strip()
        if self.config.extra_params:
            raw_name = self.config.extra_params.get("unicastName")
            if raw_name is not None and str(raw_name).strip():
                return str(raw_name).strip()
        return self._DEFAULT_UNICAST_NAME

    def _do_start(self, topology: Topology, topic_or_group: Optional[str] = None) -> None:
        if topology == Topology.UNICAST:
            unicast_name = self._resolve_unicast_name(topic_or_group)
            topic = f"{self._UNICAST_TOPIC_PREFIX}{unicast_name}"
            group_id = f"benchmark-unicast-{unicast_name}"
        elif topology == Topology.MULTICAST:
            group_name = topic_or_group or "default"
            topic = f"{self._MULTICAST_TOPIC_PREFIX}{group_name}"
            group_id = f"benchmark-multicast-{group_name}-{uuid.uuid4()}"
        elif topology == Topology.BROADCAST:
            topic = self._BROADCAST_TOPIC
            group_id = f"benchmark-broadcast-{uuid.uuid4()}"  # Group único -> cada nodo recibe todos los mensajes
        elif topology == Topology.PUBSUB:
            if not topic_or_group:
                raise ValueError("Para Topology.PUBSUB debes indicar el nombre del topic en 'topic_or_group'")
            topic = topic_or_group
            group_id = self.config.extra_params.get("group.id", f"benchmark-pubsub-{uuid.uuid4()}")
        else:
            raise NotImplementedError(f"Topología no soportada: {topology}")

        conf = {
            "bootstrap.servers": f"{self.config.host}:{self.config.port}",
            "group.id": group_id,
            "auto.offset.reset": "latest",
            "enable.auto.commit": False,
            "fetch.message.max.bytes": 16 * 1024 * 1024,
            "max.partition.fetch.bytes": 16 * 1024 * 1024,
            "max.poll.interval.ms": 300000,
        }

        extra = dict(self.config.extra_params) if self.config.extra_params else {}
        extra.pop("unicastName", None)
        sasl_user = str(extra.pop("saslUsername", "") or "").strip()
        sasl_pass = str(extra.pop("saslPassword", "") or "").strip()
        sasl_mechanism = str(extra.pop("saslMechanism", "SCRAM-SHA-256") or "SCRAM-SHA-256").strip()

        if self.config.use_encryption:
            conf["security.protocol"] = "SSL"
            conf["ssl.endpoint.identification.algorithm"] = "https"
            if self.config.ca_path:
                conf["ssl.ca.location"] = self.config.ca_path
            has_cert = bool(self.config.cert_path)
            has_key = bool(self.config.key_path)
            if has_cert != has_key:
                raise ValueError("cert_path and key_path must be configured together for mTLS")
            if has_cert:
                conf["ssl.certificate.location"] = self.config.cert_path
                conf["ssl.key.location"] = self.config.key_path
            if bool(sasl_user) != bool(sasl_pass):
                raise ValueError("saslUsername and saslPassword must be configured together")
            if sasl_user:
                conf["security.protocol"] = "SASL_SSL"
                conf["sasl.mechanism"] = sasl_mechanism
                conf["sasl.username"] = sasl_user
                conf["sasl.password"] = sasl_pass
        elif sasl_user or sasl_pass:
            raise ValueError(
                "SASL credentials require use_encryption=True to avoid transmitting secrets in plaintext"
            )

        conf.update(extra)

        topics = [topic]
        if topology != Topology.BROADCAST and topic != self._BROADCAST_TOPIC:
            topics.append(self._BROADCAST_TOPIC)

        # 3. Instanciar, suscribir y lanzar el hilo de lectura continua
        self.consumer = Consumer(conf)
        self.consumer.subscribe(topics)

        self._stop_event.clear()
        self._poll_thread = threading.Thread(target=self._poll_loop, daemon=True) #esto es porque pool es un proceso bloqueante
        self._poll_thread.start()
        logger.info("KafkaConsumer started | topology=%s | topics=%s | group_id='%s'", topology.value, topics, group_id)

    def _poll_loop(self) -> None:
        delivery_mode = self.config.reliable

        while not self._stop_event.is_set() and self.consumer is not None:
            msg = self.consumer.poll(timeout=0.5)
            if msg is None:
                continue

            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    logger.warning("Error en el consumidor de Redpanda: %s", msg.error())
                continue

            try:
                envelope = MessageEnvelope.unpack(msg.value())

                if self._is_expired(msg, envelope):
                    logger.debug("Mensaje descartado por TTL (seq=%s)", envelope.seq_id)
                    if delivery_mode != Reliability.NONE:
                        self.consumer.commit(message=msg, asynchronous=False)
                    continue

                if delivery_mode == Reliability.AT_MOST_ONE or delivery_mode==Reliability.YES:
                    self.consumer.commit(message=msg, asynchronous=False)
                    self.on_message(envelope)
                elif delivery_mode == Reliability.AT_LEAST_ONE:
                    self.on_message(envelope)
                    self.consumer.commit(message=msg, asynchronous=False)
                else:  # "none"
                    self.on_message(envelope)

            except Exception as e:
                logger.exception("Error procesando mensaje (%s): %s", delivery_mode, e)

    @staticmethod
    def _is_expired(msg, envelope: MessageEnvelope) -> bool:
        for key, value in msg.headers() or []:
            if key == "ttl-ms" and value is not None:
                age_ms = (time.time_ns() - envelope.timestamp_ns) / 1_000_000
                return age_ms > int(value.decode("utf-8"))
        return False

    def _do_close(self) -> None:
        self._stop_event.set()
        if self._poll_thread is not None and self._poll_thread.is_alive():
            self._poll_thread.join(timeout=3.0)
        if self.consumer is not None:
            self.consumer.close()
            self.consumer = None