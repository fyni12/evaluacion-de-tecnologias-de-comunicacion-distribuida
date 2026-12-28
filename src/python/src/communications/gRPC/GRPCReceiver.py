import json
import logging
from pathlib import Path
import sys
import threading
from typing import Callable, Optional

import grpc

_GRPC_DIR = str(Path(__file__).resolve().parent)
if _GRPC_DIR not in sys.path:
    sys.path.insert(0, _GRPC_DIR)

import test_pb2
import test_pb2_grpc
from communications.Strategies import (
    EndpointConfig,
    MessageEnvelope,
    ReceiverStrategy,
    Topology,
)

logger = logging.getLogger(__name__)

MAX_MESSAGE_SIZE_BYTES = 16 * 1024 * 1024


class GRPCReceiver(ReceiverStrategy):
    BROADCAST_DIRECTION = "broadcast"
    RETRY_INTERVAL_SECONDS = 5.0

    def __init__(
        self,
        config: EndpointConfig,
        on_message: Callable[[MessageEnvelope], None],
    ) -> None:
        super().__init__(config, on_message)
        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._channel: Optional[grpc.Channel] = None
        self._stub: Optional[test_pb2_grpc.GrpcTestServiceStub] = None
        self._active_call: Optional[grpc.RpcContext] = None
        self._thread: Optional[threading.Thread] = None
        self._metadata: Optional[list[tuple[str, str]]] = None

    def _build_topics(self, topology: Topology, topic_or_group: Optional[str] = None) -> list[str]:
        topics: list[str] = []
        match topology:
            case Topology.UNICAST:
                unicast_name = str(self.config.extra_params.get("unicastName", "receiver-1"))
                topics.append(unicast_name)
            case Topology.MULTICAST:
                if not topic_or_group or not topic_or_group.strip():
                    raise ValueError("Se requiere 'topic_or_group' para topología MULTICAST")
                topics.append(f"multicast.{topic_or_group}")
            case Topology.BROADCAST:
                topics.append(self.BROADCAST_DIRECTION)
            case Topology.PUBSUB:
                if not topic_or_group or not topic_or_group.strip():
                    raise ValueError("Se requiere 'topic_or_group' para topología PUBSUB")
                topics.append(f"topic.{topic_or_group}")

        if topology != Topology.BROADCAST:
            topics.append(self.BROADCAST_DIRECTION)

        return topics

    def _build_channel_credentials(self) -> grpc.ChannelCredentials:
        root_certs = None
        private_key = None
        cert_chain = None

        if self.config.ca_path:
            with open(self.config.ca_path, "rb") as f:
                root_certs = f.read()

        has_cert = bool(self.config.cert_path)
        has_key = bool(self.config.key_path)
        if has_cert != has_key:
            raise ValueError("cert_path y key_path deben configurarse juntos para mTLS")

        if has_cert:
            with open(self.config.key_path, "rb") as f:
                private_key = f.read()
            with open(self.config.cert_path, "rb") as f:
                cert_chain = f.read()

        return grpc.ssl_channel_credentials(
            root_certificates=root_certs,
            private_key=private_key,
            certificate_chain=cert_chain,
        )

    @classmethod
    def _build_service_config(cls) -> str:
        backoff = f"{int(cls.RETRY_INTERVAL_SECONDS)}s"
        service_config = {
            "methodConfig": [
                {
                    "name": [{"service": "GrpcTestService", "method": "subscribe"}],
                    "retryPolicy": {
                        "maxAttempts": 5,
                        "initialBackoff": backoff,
                        "maxBackoff": backoff,
                        "backoffMultiplier": 1.0,
                        "retryableStatusCodes": ["UNAVAILABLE"],
                    },
                }
            ]
        }
        return json.dumps(service_config)

    def _do_start(self, topology: Topology, topic_or_group: Optional[str] = None) -> None:
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                raise RuntimeError("GRPCReceiver ya está iniciado")

            token = self.config.auth_token.strip() if self.config.auth_token else ""
            if token and not self.config.use_encryption:
                raise ValueError(
                    "auth_token requires use_encryption=True to avoid transmitting bearer tokens in plaintext"
                )

            topics = self._build_topics(topology, topic_or_group)
            subscription = test_pb2.Subscription(topics=topics)

            target = f"{self.config.host}:{self.config.port}"
            options = [
                ("grpc.max_send_message_length", MAX_MESSAGE_SIZE_BYTES),
                ("grpc.max_receive_message_length", MAX_MESSAGE_SIZE_BYTES),
                ("grpc.keepalive_time_ms", 20_000),
                ("grpc.keepalive_timeout_ms", 10_000),
                ("grpc.keepalive_permit_without_calls", 1),
                ("grpc.enable_retries", 1),
                ("grpc.service_config", self._build_service_config()),
            ]

            if self.config.use_encryption:
                credentials = self._build_channel_credentials()
                self._channel = grpc.secure_channel(target, credentials, options=options)
            else:
                self._channel = grpc.insecure_channel(target, options=options)

            self._stub = test_pb2_grpc.GrpcTestServiceStub(self._channel)
            self._metadata = [("authorization", f"Bearer {token}")] if token else None
            self._stop_event.clear()

            self._thread = threading.Thread(
                target=self._listen_loop,
                args=(subscription,),
                daemon=True,
                name="GRPCReceiverThread",
            )
            self._thread.start()
            logger.info("gRPC Receiver started (topics: %s)", topics)

    def _listen_loop(self, subscription: test_pb2.Subscription) -> None:
        while not self._stop_event.is_set():
            call: Optional[grpc.RpcContext] = None
            try:
                stub = self._stub
                if stub is None:
                    break
                call = stub.subscribe(subscription, metadata=self._metadata)
                with self._lock:
                    if self._stop_event.is_set():
                        call.cancel()
                        break
                    self._active_call = call

                for envelope in call:
                    if self._stop_event.is_set():
                        break
                    msg = MessageEnvelope.unpack(envelope.data.data)
                    self.on_message(msg)

                if not self._stop_event.is_set():
                    logger.info(
                        "Stream gRPC cerrado por el servidor; reintentando en %.1f segundos",
                        self.RETRY_INTERVAL_SECONDS,
                    )
            except grpc.RpcError as exc:
                if self._stop_event.is_set() and exc.code() == grpc.StatusCode.CANCELLED:
                    break
                logger.warning(
                    "Stream gRPC desconectado (%s: %s); reintentando en %.1f segundos",
                    exc.code(),
                    exc.details(),
                    self.RETRY_INTERVAL_SECONDS,
                )
            except Exception:
                logger.exception("Error procesando mensaje gRPC; suscripción detenida")
                self._stop_event.set()
                break
            finally:
                with self._lock:
                    if self._active_call is call:
                        self._active_call = None

            if self._stop_event.wait(timeout=self.RETRY_INTERVAL_SECONDS):
                break

    def _do_close(self) -> None:
        with self._lock:
            self._stop_event.set()
            call = self._active_call
            self._active_call = None
            channel = self._channel
            self._channel = None
            self._stub = None
            thread = self._thread
            self._thread = None
            self._metadata = None

        if call is not None:
            call.cancel()

        if channel is not None:
            channel.close()

        if thread is not None and thread.is_alive():
            thread.join(timeout=5.0)
            if thread.is_alive():
                logger.warning("El hilo de GRPCReceiver no se detuvo en 5 segundos")
