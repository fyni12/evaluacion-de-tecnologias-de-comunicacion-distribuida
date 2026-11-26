import logging
import queue
import threading
from typing import Callable, Dict, Iterator

import grpc

import test_pb2
import test_pb2_grpc
from src.communications.Strategies import MessageEnvelope

logger = logging.getLogger(__name__)


class GrpcServicerImp(test_pb2_grpc.GrpcTestServiceServicer):
    """Implementación del contrato definido en test.proto."""

    BROADCAST_TARGET = "ALL"

    def __init__(self, on_message: Callable[[MessageEnvelope], None]):
        self.on_message = on_message
        self._forward_map: Dict[str, queue.Queue[test_pb2.VarPackage]] = {}
        self._lock = threading.Lock()

    def unidirectionalRPC(
        self, request: test_pb2.VarPackage, context: grpc.ServicerContext
    ) -> test_pb2.EmptyMsg:
        try:
            envelope = MessageEnvelope.unpack(request.data)
            self.on_message(envelope)
            return test_pb2.EmptyMsg()
        except Exception as e:
            logger.exception("Error procesando unidirectionalRPC")
            context.abort(grpc.StatusCode.INTERNAL, str(e))

    def clientStreamingRPC(
        self,
        request_iterator: Iterator[test_pb2.VarPackage],
        context: grpc.ServicerContext,
    ) -> test_pb2.VarPackage:
        received_count = 0
        try:
            for request in request_iterator:
                envelope = MessageEnvelope.unpack(request.data)
                self.on_message(envelope)
                received_count += 1
            return test_pb2.VarPackage(data=f"ACK:{received_count}".encode("utf-8"))
        except Exception as e:
            logger.exception("Error procesando clientStreamingRPC")
            context.abort(grpc.StatusCode.INTERNAL, str(e))

    def subscribe(
        self, request: test_pb2.Suscription, context: grpc.ServicerContext
    ) -> Iterator[test_pb2.VarPackage]:
        host = request.id
        client_queue: queue.Queue[test_pb2.VarPackage] = queue.Queue()

        with self._lock:
            self._forward_map[host] = client_queue
        logger.info("Cliente suscrito: %s", host)

        try:
            while context.is_active():
                try:
                    # Timeout breve para comprobar periódicamente si el cliente sigue conectado
                    payload = client_queue.get(timeout=0.5)
                    yield payload
                except queue.Empty:
                    continue
        finally:
            with self._lock:
                if self._forward_map.get(host) is client_queue:
                    del self._forward_map[host]
            logger.info("Cliente desconectado y eliminado: %s", host)

    def _safe_send(
        self,
        receiver_id: str,
        client_queue: queue.Queue[test_pb2.VarPackage],
        payload: test_pb2.VarPackage,
    ) -> None:
        try:
            client_queue.put_nowait(payload)
        except Exception:
            logger.warning(
                "No se pudo encolar mensaje para %s (cliente desconectado). Eliminando entrada.",
                receiver_id,
            )
            with self._lock:
                if self._forward_map.get(receiver_id) is client_queue:
                    del self._forward_map[receiver_id]

    def _dispatch_message(self, target: str, payload: test_pb2.VarPackage) -> None:
        with self._lock:
            subscribers = list(self._forward_map.items())
            exact_queue = self._forward_map.get(target)

        if target == self.BROADCAST_TARGET:
            for client_id, client_queue in subscribers:
                self._safe_send(client_id, client_queue, payload)
            return

        if exact_queue is not None:
            self._safe_send(target, exact_queue, payload)
        else:
            group_prefix = f"{target}:"
            for client_id, client_queue in subscribers:
                if client_id.startswith(group_prefix):
                    self._safe_send(client_id, client_queue, payload)

    def forwardMessage(
        self,
        request_iterator: Iterator[test_pb2.VarPackageEnvelope],
        context: grpc.ServicerContext,
    ) -> test_pb2.EmptyMsg:
        try:
            for envelope in request_iterator:
                self._dispatch_message(envelope.receiver_or_group, envelope.data)
            return test_pb2.EmptyMsg()
        except Exception as e:
            logger.exception("Error reenviando mensaje en forwardMessage")
            context.abort(grpc.StatusCode.INTERNAL, str(e))