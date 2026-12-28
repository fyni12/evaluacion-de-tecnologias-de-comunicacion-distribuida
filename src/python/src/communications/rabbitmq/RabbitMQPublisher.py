from datetime import timedelta
import queue
import struct
import threading
import time
from typing import Dict, Optional, Set, Tuple

from rabbitmq_amqp_python_client import (
    AddressHelper,
    AmqpUri,
    Connection,
    Delivery,
    Environment,
    ExchangeSpecification,
    ExchangeType,
    Message,
    PosixClientCert,
    PosixSslConfigurationContext,
    Publisher,
    RecoveryConfiguration,
)

from communications.Strategies import (
    Capability,
    EndpointConfig,
    Reliability,
    SenderStrategy,
)

class RabbitMQPublisher(SenderStrategy):
    EXCHANGE_NAME = "PUBSUB_EXCHANGE"

    def __init__(self, config: EndpointConfig):
        super().__init__(config)
        self.environment: Optional[Environment] = None
        self.connection: Optional[Connection] = None
        self.publisher: Optional[Publisher] = None

        self._pending_messages: Dict[int, Message] = {}
        self._publish_queue: queue.Queue[Optional[Tuple[int, Message]]] = queue.Queue()
        self._in_flight: int = 0
        self._in_flight_cond = threading.Condition()
        self._stop_event = threading.Event()
        self._worker_thread: Optional[threading.Thread] = None

    @property
    def capabilities(self) -> Set[Capability]:
        return {
            Capability.BROADCAST,
            Capability.UNICAST,
            Capability.MULTICAST,
            Capability.NATIVE_ENCRYPTION,
            Capability.PERSISTENCE,
            Capability.PUBSUB,
            Capability.QOS_PRIORITY,
            Capability.QOS_TTL,
            Capability.STREAMING,
        }

    def _do_start(self) -> None:
        self.logger.info("Starting RabbitMQ publisher...")

        is_encrypted = self.config.use_encryption
        sasl_mechanism = (
            str(self.config.extra_params.get("rabbitMQSaslMechanism", "PLAIN")).strip().upper()
        )
        use_external_sasl = is_encrypted and sasl_mechanism == "EXTERNAL"

        if use_external_sasl:
            if not self.config.cert_path or not self.config.key_path:
                raise ValueError(
                    "cert_path and key_path are required for RabbitMQ SASL EXTERNAL authentication"
                )
            uri = AmqpUri(
                schema="amqps",
                host=self.config.host,
                port=self.config.port,
            )
        else:
            raw_user = self.config.extra_params.get("rabbitMQUser")
            raw_password = self.config.extra_params.get("rabbitMQPassword")
            user = str(raw_user).strip() if raw_user is not None else ("" if is_encrypted else "guest")
            password = str(raw_password) if raw_password is not None else ("" if is_encrypted else "guest")
            if is_encrypted and (not user or not password or user.lower() == "guest"):
                raise ValueError(
                    "Non-default rabbitMQUser and rabbitMQPassword (or rabbitMQSaslMechanism=EXTERNAL) are required when use_encryption=True"
                )
            scheme = "amqps" if is_encrypted else "amqp"
            uri = AmqpUri(
                schema=scheme,
                host=self.config.host,
                port=self.config.port,
                user=user,
                password=password,
            )

        ssl_context = None
        if is_encrypted:
            verify_host = (
                str(self.config.extra_params.get("rabbitMQVerifyHost", "true")).lower()
                == "true"
            )
            if not verify_host:
                raise ValueError(
                    "Disabling TLS hostname verification (rabbitMQVerifyHost=false) is not allowed"
                )

            has_cert = bool(self.config.cert_path)
            has_key = bool(self.config.key_path)
            if has_cert != has_key:
                raise ValueError("cert_path and key_path must be configured together for mTLS")

            if self.config.ca_path:
                client_cert = None
                if has_cert:
                    client_cert = PosixClientCert(
                        client_cert=self.config.cert_path,
                        client_key=self.config.key_path,
                    )
                ssl_context = PosixSslConfigurationContext(
                    ca_cert=self.config.ca_path,
                    client_cert=client_cert,
                )

        self.environment = Environment(
            amqp_uri=uri,
            ssl_context=ssl_context,
            recovery_configuration=RecoveryConfiguration(
                back_off_reconnect_interval=timedelta(seconds=10)
            ),
        )

        self.connection = self.environment.connection()
        self.connection.dial()

        management = self.connection.management()
        try:
            management.declare_exchange(
                exchange_specification=ExchangeSpecification(
                    name=self.EXCHANGE_NAME,
                    is_auto_delete=False,
                    exchange_type=ExchangeType.topic,
                )
            )
        finally:
            management.close()

        self.publisher = self.connection.publisher()
        self._start_publish_worker()

        self.logger.info("RabbitMQ publisher started")

    def send_unicast(self, payload: bytes, priority: int = 0) -> None:
        routing_key = str(self.config.extra_params.get("unicastName", "receiver-1"))
        self._send_with_routing_key(payload, routing_key, priority)

    def send_multicast(self, payload: bytes, group: str, priority: int = 0) -> None:
        self._send_with_routing_key(payload, f"multicast.{group}", priority)

    def send_broadcast(self, payload: bytes, priority: int = 0) -> None:
        self._send_with_routing_key(payload, "broadcast", priority)

    def send_topic(self, payload: bytes, topic: str, priority: int = 0) -> None:
        self._send_with_routing_key(payload, f"topic.{topic}", priority)

    def _send_with_routing_key(
        self, payload: bytes, routing_key: str, priority: int
    ) -> None:
        if self.publisher is None:
            raise RuntimeError("El publisher no está inicializado, llama a start()")

        packet = self._wrap(payload=payload, priority=priority)
        seq = struct.unpack("!Q", packet[:8])[0]
        address = AddressHelper.exchange_address(self.EXCHANGE_NAME, routing_key)

        msg_kwargs = {
            "body": packet,
            "address": address,
            "durable": self.config.persistent,
            "priority": priority,
            "id": seq,
        }
        if self.config.default_ttl_ms is not None:
            msg_kwargs["ttl"] = self.config.default_ttl_ms / 1000.0

        msg = Message(**msg_kwargs)
        self._publish_with_tracking(seq, msg)

    def flush(self, timeout: float = 5.0) -> None:
        deadline = time.monotonic() + max(0.0, timeout)
        with self._in_flight_cond:
            while self._in_flight > 0:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    self.logger.warning(
                        "Flush expiró tras %s s con %d mensajes pendientes",
                        timeout,
                        self._in_flight,
                    )
                    break
                self._in_flight_cond.wait(timeout=remaining)

    def _should_retry(self) -> bool:
        return self.config.reliable in (Reliability.AT_LEAST_ONE, Reliability.YES)

    def _publish_with_tracking(self, seq: int, msg: Message) -> None:
        with self._in_flight_cond:
            self._in_flight += 1
            self._pending_messages[seq] = msg
        self._publish_queue.put((seq, msg))

    def _mark_done(self, seq: int) -> None:
        with self._in_flight_cond:
            self._pending_messages.pop(seq, None)
            self._in_flight = max(0, self._in_flight - 1)
            if self._in_flight == 0:
                self._in_flight_cond.notify_all()

    def _handle_failure(self, seq: int, msg: Message) -> None:
        if self._should_retry() and not self._stop_event.is_set():
            self._publish_queue.put((seq, msg))
        else:
            self._mark_done(seq)

    def _start_publish_worker(self) -> None:
        self._stop_event.clear()
        self._worker_thread = threading.Thread(
            target=self._publish_worker,
            name="rabbitmq-publish-worker",
            daemon=True,
        )
        self._worker_thread.start()

    def _publish_worker(self) -> None:
        while not self._stop_event.is_set():
            try:
                item = self._publish_queue.get(timeout=0.1)
            except queue.Empty:
                continue

            if item is None:
                break

            seq, msg = item
            if self.publisher is None:
                self._mark_done(seq)
                continue

            try:
                delivery = self.publisher.publish(msg)
                if delivery.remote_state == Delivery.ACCEPTED:
                    self._mark_done(seq)
                else:
                    self.logger.warning(
                        "Mensaje fallido (status=%s, seq=%s)",
                        delivery.remote_state,
                        seq,
                    )
                    self._handle_failure(seq, msg)
            except Exception as exc:
                self.logger.warning("Mensaje fallido (seq=%s): %s", seq, exc)
                self._handle_failure(seq, msg)

    def close(self) -> None:
        self._stop_event.set()
        if self._worker_thread is not None and self._worker_thread.is_alive():
            self._publish_queue.put(None)
            self._worker_thread.join(timeout=2.0)

        if self.publisher is not None:
            self.publisher.close()
            self.publisher = None
        if self.connection is not None:
            self.connection.close()
            self.connection = None
        if self.environment is not None:
            self.environment.close()
            self.environment = None
