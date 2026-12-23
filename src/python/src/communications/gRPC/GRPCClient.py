import json
from pathlib import Path
import sys
from typing import Optional, Set

import grpc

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

    @property
    def capabilities(self) -> Set[Capability]:
        return {
            Capability.UNICAST,
            Capability.MULTICAST,
            Capability.BROADCAST,
            Capability.PUBSUB,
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
        self._metadata = (
            [("authorization", f"Bearer {self.config.auth_token}")]
            if self.config.auth_token
            else None
        )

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

    def _send_envelope(self, payload: bytes, topic: str, priority: int) -> None:
        if self.stub is None:
            raise RuntimeError("El sender no está iniciado. Llama a start() primero.")

        packed = self._wrap(payload, priority)
        packet = test_pb2.VarPackage(data=packed)
        envelope = test_pb2.VarPackageEnvelope(
            data=packet,
            topic=topic,
        )
        self.stub.send(envelope, metadata=self._metadata)

    def send_unicast(self, payload: bytes, priority: int = 0) -> None:
        unicast_name = str(self.config.extra_params.get("unicastName", "receiver-1"))
        self._send_envelope(payload, unicast_name, priority)

    def send_multicast(self, payload: bytes, group: str, priority: int = 0) -> None:
        self._send_envelope(payload, f"multicast.{group}", priority)

    def send_broadcast(self, payload: bytes, priority: int = 0) -> None:
        self._send_envelope(payload, self.BROADCAST_DIRECTION, priority)

    def send_topic(self, payload: bytes, topic: str, priority: int = 0) -> None:
        self._send_envelope(payload, topic, priority)

    def flush(self, timeout: float = 5.0) -> None:
        # Las llamadas unary send() ya confirman entrega en el broker de forma síncrona.
        pass

    def close(self) -> None:
        if self.channel is not None:
            self.channel.close()
            self.channel = None
            self.stub = None
            self._metadata = None


GRPCClient = GrpcSenderStrategy
