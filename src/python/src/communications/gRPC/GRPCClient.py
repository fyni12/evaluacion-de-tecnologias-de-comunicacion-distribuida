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

    def __init__(self, config: EndpointConfig, host_name: Optional[str] = None):
        super().__init__(config)
        self.host_name = host_name
        self.channel: Optional[grpc.Channel] = None
        self.stub: Optional[test_pb2_grpc.GrpcTestServiceStub] = None

        # Gestión del flujo continuo (modo STREAM)
        self._stream_queue: Optional[queue.Queue[Optional[test_pb2.VarPackage]]] = None
        self._stream_thread: Optional[threading.Thread] = None
        self._stream_lock = threading.Lock()

        # Gestión del stream de reenvío (Multicast / Broadcast)
        self._forward_queue: Optional[queue.Queue[Optional[test_pb2.VarPackageEnvelope]]] = None
        self._forward_thread: Optional[threading.Thread] = None
        self._forward_lock = threading.Lock()

        # Gestión de la suscripción al servidor
        self._subscribe_call: Optional[grpc.RpcContext] = None
        self._subscribe_thread: Optional[threading.Thread] = None

    @property
    def capabilities(self) -> Set[Capability]:
        return {
            Capability.UNICAST,
            Capability.MULTICAST,
            Capability.BROADCAST,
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

        self._subscribe_to_server()

        if self.config.mode == TransmissionMode.STREAM:
            self._open_client_stream()

        elapsed_ns = time.perf_counter_ns() - start_ns
        return elapsed_ns / 1_000_000.0

    def _subscribe_to_server(self) -> None:
        if self.host_name is None:
            raise ValueError("Por favor introduzca host_name")

        subscription = test_pb2.Suscription(id=self.host_name)
        call = self.stub.subscribe(subscription)
        self._subscribe_call = call

        def run_subscribe() -> None:
            try:
                for received_packet in call:
                    logger.debug(
                        "Paquete recibido por suscripción: %d bytes",
                        len(received_packet.data),
                    )
                logger.info("Stream de suscripción gRPC cerrado por el servidor.")
            except grpc.RpcError as e:
                if e.code() != grpc.StatusCode.CANCELLED:
                    logger.warning("Error en el stream de suscripción gRPC: %s", e.details())

        self._subscribe_thread = threading.Thread(target=run_subscribe, daemon=True)
        self._subscribe_thread.start()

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

    def _open_forward_stream(self) -> None:
        with self._forward_lock:
            if self._forward_thread is not None and self._forward_thread.is_alive():
                return

            q: queue.Queue[Optional[test_pb2.VarPackageEnvelope]] = queue.Queue()
            self._forward_queue = q

            def envelope_iterator():
                while True:
                    envelope = q.get()
                    if envelope is None:
                        break
                    yield envelope

            def run_forward():
                try:
                    self.stub.forwardMessage(envelope_iterator())
                except grpc.RpcError as e:
                    logger.warning("Error en forwardMessage: %s", e.details())
                finally:
                    with self._forward_lock:
                        if self._forward_queue is q:
                            self._forward_queue = None
                            self._forward_thread = None

            self._forward_thread = threading.Thread(target=run_forward, daemon=True)
            self._forward_thread.start()

    def _send_envelope(self, payload: bytes, receiver_or_group: str, priority: int) -> None:
        if self.stub is None:
            raise RuntimeError("El sender no está iniciado. Llama a start() primero.")

        packed = self._wrap(payload, priority)
        packet = test_pb2.VarPackage(data=packed)
        envelope = test_pb2.VarPackageEnvelope(
            data=packet,
            receiver_or_group=receiver_or_group,
        )

        if (
            self._forward_queue is None
            or self._forward_thread is None
            or not self._forward_thread.is_alive()
        ):
            self._open_forward_stream()

        assert self._forward_queue is not None
        self._forward_queue.put(envelope)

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
        self._send_envelope(payload, group, priority)

    def send_broadcast(self, payload: bytes, priority: int = 0) -> None:
        self._send_envelope(payload, "ALL", priority)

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

        with self._forward_lock:
            fq = self._forward_queue
            ft = self._forward_thread
            self._forward_queue = None
            self._forward_thread = None

        if fq is not None:
            fq.put(None)
        if ft is not None and ft.is_alive():
            ft.join(timeout=2.0)

        if self._subscribe_call is not None:
            self._subscribe_call.cancel()
            self._subscribe_call = None

        if self.channel is not None:
            self.channel.close()
            self.channel = None