import logging
from typing import Callable

import grpc

import test_pb2
import test_pb2_grpc
from src.communications.Strategies import MessageEnvelope

logger = logging.getLogger(__name__)


class GrpcServicerImp(test_pb2_grpc.GrpcTestServiceServicer):
    """Implementación del contrato definido en test.proto."""

    def __init__(self, on_message: Callable[[MessageEnvelope], None]):
        self.on_message = on_message

    def unidirectionalRPC(self, request: test_pb2.VarPackage, context: grpc.ServicerContext) -> test_pb2.EmptyMsg:
        try:
            envelope = MessageEnvelope.unpack(request.data)
            self.on_message(envelope)
            return test_pb2.EmptyMsg()
        except Exception as e:
            logger.exception("Error procesando unidirectionalRPC")
            context.abort(grpc.StatusCode.INTERNAL, str(e))

    def clientStreamingRPC(self, request_iterator, context: grpc.ServicerContext) -> test_pb2.VarPackage:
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