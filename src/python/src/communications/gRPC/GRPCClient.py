import logging
import queue
import threading
import time
from typing import Optional, Set

import grpc

import test_pb2
import test_pb2_grpc
from communications.Strategies import (
    Capability,
    EndpointConfig,
    SenderStrategy,
    TransmissionMode,
)

logger = logging.getLogger(__name__)

# Límite de 16 MB para soportar los payloads grandes (1-10 MB) del Escenario 6
MAX_MESSAGE_SIZE_BYTES = 16 * 1024 * 1024


class GrpcSenderStrategy(SenderStrategy):
    """Implementación de SenderStrategy para gRPC (soporta modo UNARY y STREAM)."""

    def __init__(self, config: EndpointConfig):
        super().__init__(config)
        self.channel: Optional[grpc.Channel] = None
        self.stub: Optional[test_pb2_grpc.GrpcTestServiceStub] = None

        # Gestión del flujo continuo (modo STREAM)
        self._stream_queue: Optional[queue.Queue[Optional[test_pb2.VarPackage]]] = None
        self._stream_thread: Optional[threading.Thread] = None
        self._stream_lock = threading.Lock()

    @property
    def capabilities(self) -> Set[Capability]:
        return {
            Capability.UNICAST,
            Capability.STREAMING,
            Capability.NATIVE_ENCRYPTION,
        }

    def start(self) -> float:
        start_ns = time.perf_counter_ns()

        target = f"{self.config.host}:{self.config.port}"
        options = [
            ("grpc.max_send_message_length", MAX_MESSAGE_SIZE_BYTES),
            ("grpc.max_receive_message_length", MAX_MESSAGE_SIZE_BYTES),
        ]

        if self.config.use_encryption:
            credentials = self._build_channel_credentials()
            self.channel = grpc.secure_channel(target, credentials, options=options)
        else:
            self.channel = grpc.insecure_channel(target, options=options)

        # Forzamos el handshake TCP/TLS ahora para aislar el coste de establecimiento de sesión
        grpc.channel_ready_future(self.channel).result(timeout=5.0)

        self.stub = test_pb2_grpc.GrpcTestServiceStub(self.channel)

        if self.config.mode == TransmissionMode.STREAM:
            self._open_client_stream()

        elapsed_ns = time.perf_counter_ns() - start_ns
        return elapsed_ns / 1_000_000.0  

    def _build_channel_credentials(self) -> grpc.ChannelCredentials:
        root_certs = None
        private_key = None
        cert_chain = None

        if self.config.ca_path:
            with open(self.config.ca_path, "rb") as f:
                root_certs = f.read()
        if self.config.key_path and self.config.cert_path:
            with open(self.config.key_path, "rb") as f:
                private_key = f.read()
            with open(self.config.cert_path, "rb") as f:
                cert_chain = f.read()

        return grpc.ssl_channel_credentials(
            root_certificates=root_certs,
            private_key=private_key,
            certificate_chain=cert_chain,
        )

    def _open_client_stream(self) -> None:
        with self._stream_lock:
            if self._stream_thread is not None and self._stream_thread.is_alive():
                return

            q: queue.Queue[Optional[test_pb2.VarPackage]] = queue.Queue()
            self._stream_queue = q

            def request_iterator():
                while True:
                    packet = q.get()
                    if packet is None:
                        break
                    yield packet

            def run_stream():
                try:
                    response = self.stub.clientStreamingRPC(request_iterator())
                    logger.debug("Stream cerrado con respuesta: %s", response.data)
                except grpc.RpcError as e:
                    logger.warning("Error en clientStreamingRPC: %s", e.details())

            self._stream_thread = threading.Thread(target=run_stream, daemon=True)
            self._stream_thread.start()

    def send_unicast(self, payload: bytes, priority: int = 0) -> None:
        if self.stub is None:
            raise RuntimeError("El sender no está iniciado. Llama a start() primero.")

        packed = self._wrap(payload, priority)
        packet = test_pb2.VarPackage(data=packed)

        if self.config.mode == TransmissionMode.UNARY:
            try:
                self.stub.unidirectionalRPC(packet)
            except grpc.RpcError as e:
                logger.warning("Error enviando unidirectionalRPC: %s", e.details())
                raise
        else:
            if self._stream_queue is None or self._stream_thread is None or not self._stream_thread.is_alive():
                self._open_client_stream()
            self._stream_queue.put(packet)

    def send_multicast(self, payload: bytes, group: str, priority: int = 0) -> None:
        raise NotImplementedError("gRPC es punto a punto y no soporta multicast nativo")

    def send_broadcast(self, payload: bytes, priority: int = 0) -> None:
        raise NotImplementedError("gRPC es punto a punto y no soporta broadcast nativo")

    def send_topic(self, payload: bytes, topic: str, priority: int = 0) -> None:
        raise NotImplementedError("gRPC no soporta pub/sub basado en topics")

    def flush(self, timeout: float = 5.0) -> None:
        if self.config.mode == TransmissionMode.STREAM:
            with self._stream_lock:
                q = self._stream_queue
                t = self._stream_thread
                self._stream_queue = None
                self._stream_thread = None

            if q is not None:
                q.put(None)  # Señal de fin de stream para el iterador
            if t is not None and t.is_alive():
                t.join(timeout=timeout)
                if t.is_alive():
                    logger.warning("Timeout en flush() esperando cierre del stream gRPC.")

    def close(self) -> None:
        self.flush(timeout=3.0)
        if self.channel is not None:
            self.channel.close()
            self.channel = None