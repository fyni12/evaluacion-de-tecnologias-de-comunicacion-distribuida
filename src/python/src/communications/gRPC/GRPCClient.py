import json
import logging
from pathlib import Path
import queue
import sys
import threading
from typing import Iterator, Optional, Set

import grpc

logger = logging.getLogger(__name__)

_GRPC_DIR = str(Path(__file__).resolve().parent)
if _GRPC_DIR not in sys.path:
    sys.path.insert(0, _GRPC_DIR)

import test_pb2
import test_pb2_grpc
from communications.Strategies import (
    Capability,
    EndpointConfig,
    SenderStrategy,
)

# Límite de 16 MB para soportar los payloads grandes (1-10 MB) del Escenario 6
MAX_MESSAGE_SIZE_BYTES = 16 * 1024 * 1024


class GrpcSenderStrategy(SenderStrategy):
    """Implementación de SenderStrategy para gRPC acorde a test.proto."""

    BROADCAST_DIRECTION = "broadcast"
    RETRY_INTERVAL_SECONDS = 5.0

    def __init__(self, config: EndpointConfig) -> None:
        super().__init__(config)
        self.channel: Optional[grpc.Channel] = None
        self.stub: Optional[test_pb2_grpc.GrpcTestServiceStub] = None
        self._metadata: Optional[list[tuple[str, str]]] = None
        self._stream_lock = threading.Lock()
        self._send_queue: Optional["queue.Queue[Optional[test_pb2.VarPackageEnvelope]]"] = None
        self._send_future: Optional[grpc.Future] = None

    @property
    def capabilities(self) -> Set[Capability]:
        return {
            Capability.UNICAST,
            Capability.MULTICAST,
            Capability.BROADCAST,
            Capability.PUBSUB,
            Capability.STREAMING,
            Capability.NATIVE_ENCRYPTION,
        }

    @classmethod
    def _build_service_config(cls) -> str:
        backoff = f"{int(cls.RETRY_INTERVAL_SECONDS)}s"
        service_config = {
            "methodConfig": [
                {
                    "name": [{"service": "GrpcTestService", "method": "send"}],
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

    def _do_start(self) -> None:
        if self.channel is not None:
            raise RuntimeError("GrpcSenderStrategy ya está iniciado")

        token = self.config.auth_token.strip() if self.config.auth_token else ""
        if token and not self.config.use_encryption:
            raise ValueError(
                "auth_token requires use_encryption=True to avoid transmitting bearer tokens in plaintext"
            )

        target = f"{self.config.host}:{self.config.port}"
        options = [
            ("grpc.max_send_message_length", MAX_MESSAGE_SIZE_BYTES),
            ("grpc.max_receive_message_length", MAX_MESSAGE_SIZE_BYTES),
            ("grpc.enable_retries", 1),
            ("grpc.service_config", self._build_service_config()),
        ]

        if self.config.use_encryption:
            credentials = self._build_channel_credentials()
            self.channel = grpc.secure_channel(target, credentials, options=options)
        else:
            self.channel = grpc.insecure_channel(target, options=options)

        # Forzamos el handshake TCP/TLS ahora para aislar el coste de establecimiento de sesión
        grpc.channel_ready_future(self.channel).result(timeout=5.0)

        self.stub = test_pb2_grpc.GrpcTestServiceStub(self.channel)
        self._metadata = [("authorization", f"Bearer {token}")] if token else None
        with self._stream_lock:
            self._open_stream_locked()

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

    @staticmethod
    def _request_iterator(
        send_queue: "queue.Queue[Optional[test_pb2.VarPackageEnvelope]]",
    ) -> Iterator[test_pb2.VarPackageEnvelope]:
        while True:
            envelope = send_queue.get()
            if envelope is None:
                break
            yield envelope

    def _open_stream_locked(self) -> None:
        assert self.stub is not None
        send_queue: "queue.Queue[Optional[test_pb2.VarPackageEnvelope]]" = queue.Queue()
        self._send_queue = send_queue
        self._send_future = self.stub.send.future(
            self._request_iterator(send_queue),
            metadata=self._metadata,
        )

    def _send_envelope(self, payload: bytes, topic: str, priority: int) -> None:
        if self.stub is None:
            raise RuntimeError("El sender no está iniciado. Llama a start() primero.")

        packed = self._wrap(payload, priority)
        packet = test_pb2.VarPackage(data=packed)
        envelope = test_pb2.VarPackageEnvelope(
            data=packet,
            topic=topic,
        )
        with self._stream_lock:
            if self._send_queue is None or self._send_future is None:
                # flush() half-closes the stream; reopen it lazily so the sender stays usable
                self._open_stream_locked()
            assert self._send_queue is not None and self._send_future is not None
            if self._send_future.done():
                err = self._send_future.exception()
                if err is not None:
                    raise err
                raise RuntimeError("El stream de envío gRPC ya ha finalizado.")
            self._send_queue.put(envelope)

    def send_unicast(self, payload: bytes, priority: int = 0) -> None:
        unicast_name = str(self.config.extra_params.get("unicastName", "receiver-1"))
        self._send_envelope(payload, unicast_name, priority)

    def send_multicast(self, payload: bytes, group: str, priority: int = 0) -> None:
        self._send_envelope(payload, f"multicast.{group}", priority)

    def send_broadcast(self, payload: bytes, priority: int = 0) -> None:
        self._send_envelope(payload, self.BROADCAST_DIRECTION, priority)

    def send_topic(self, payload: bytes, topic: str, priority: int = 0) -> None:
        self._send_envelope(payload, f"topic.{topic}", priority)

    def flush(self, timeout: float = 5.0) -> None:
        with self._stream_lock:
            send_queue = self._send_queue
            send_future = self._send_future
            self._send_queue = None
            self._send_future = None
            if send_queue is not None:
                send_queue.put(None)

        if send_future is not None:
            try:
                send_future.result(timeout=timeout)
            except grpc.FutureTimeoutError:
                send_future.cancel()
                raise

    def close(self) -> None:
        try:
            self.flush(timeout=5.0)
        except Exception as exc:
            logger.warning("Error al vaciar el stream gRPC durante close(): %s", exc)
        if self.channel is not None:
            self.channel.close()
            self.channel = None
            self.stub = None
            self._metadata = None


GRPCClient = GrpcSenderStrategy
